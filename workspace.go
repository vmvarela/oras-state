package orasstate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3/registry"
	orasProperties "github.com/oras-project/oras-go/v3/registry/remote/properties"
	"golang.org/x/sync/errgroup"
)

// workspaceIDFromTag distinguishes provider tags from unrelated OCI artifacts.
// The full tag and the original-name annotation must both validate: a legacy
// literal name can look exactly like a SHA-256 identifier.
func workspaceIDFromTag(tag string) (string, bool) {
	for _, prefix := range []string{stateTagPrefix, lockTagPrefix, unlockedTagPrefix, markerTagPrefix} {
		if strings.HasPrefix(tag, prefix) {
			return strings.TrimPrefix(tag, prefix), true
		}
	}
	if strings.HasPrefix(tag, stateVersionTagPrefix) {
		base, _, ok := splitStateVersionTag(tag)
		if !ok {
			return "", true
		}
		return strings.TrimPrefix(base, stateVersionTagPrefix), true
	}
	return "", false
}

// reservedWorkspaceTags lists the repository and rejects legacy and mixed
// layouts by tag name alone, even when only locks/history remain: every
// reserved tag must carry a 64-character identifier. It reads no manifests.
// It is not cached: objects can change between RPCs.
func reservedWorkspaceTags(ctx context.Context, repo *orasRepositoryClient) ([]string, error) {
	tags, err := listRepoTags(ctx, repo.inner)
	if isNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("checking workspace storage format: %w", err)
	}
	var reservedTags []string
	for _, tag := range tags {
		id, reserved := workspaceIDFromTag(tag)
		if !reserved {
			continue
		}
		if len(id) != 64 {
			return nil, fmt.Errorf("legacy workspace tag %q detected: stop all writers and migrate verified state to an empty repository; do not mix provider storage formats", tag)
		}
		if err := (orasProperties.Reference{Tag: tag}).ValidateTag(); err != nil {
			return nil, err
		}
		reservedTags = append(reservedTags, tag)
	}
	return reservedTags, nil
}

func validateWorkspaceManifest(m ocispec.Manifest, tag, workspace string) error {
	name, ok := m.Annotations[annotationWorkspace]
	if !ok || name != workspace {
		return fmt.Errorf("workspace identity mismatch at tag %q: refusing access; stop writers and restore verified metadata", tag)
	}
	return nil
}

// validateWorkspaceMarker checks the exact marker identity used as evidence or
// as a deletion target: the original-name annotation must match, the artifact
// type must be the marker's own, and the manifest must carry no layers.
func validateWorkspaceMarker(m ocispec.Manifest, tag, workspace string) error {
	if err := validateWorkspaceManifest(m, tag, workspace); err != nil {
		return err
	}
	if m.ArtifactType != artifactTypeWorkspaceMarker {
		return fmt.Errorf("unexpected workspace marker artifactType %q for %q", m.ArtifactType, tag)
	}
	if len(m.Layers) != 0 {
		return fmt.Errorf("workspace marker %q has %d layers; expected none", tag, len(m.Layers))
	}
	return nil
}

// workspaceObservation is the per-operation view of the repository listing.
// It is neither CAS nor authoritative absence: tags can move after observation.
type workspaceObservation struct {
	statePresent  bool
	markerPresent bool
	tagsListed    bool
	reservedTags  []string
	stateManifest *ocispec.Manifest
	stateDigest   string
	unlockMarker  *preparedLock
}

// checkWorkspace is a preflight, NOT CAS. It neither fences old binaries nor
// closes the existing verify-to-write window. Its result is per-operation:
// tag names are checked repo-wide, and annotations only for own mutable tags.
//
// It returns the listing-derived observation so callers can reuse current-tag
// and marker presence without a second listing. Get may reuse the observed
// state manifest; nil means unobserved, not absent. Marker manifests are NOT read
// here: the marker is validated only where it is used as evidence or deleted,
// so Unlock/VerifyLock/history reads stay usable on marker-only state.
//
// The state/lock/unlocked identity reads are independent and run in parallel.
// When several fail, the first to return is reported: the sequential
// short-circuit is lost, but the cost stays bounded at three reads.
func (wc *workspaceClient) checkWorkspace(ctx context.Context) (workspaceObservation, error) {
	return wc.checkWorkspaceTags(ctx, false)
}

// checkBeforeLockRead is only for paths that unconditionally fetch and
// validate the lock themselves before any mutation. Keep the final fresh
// read, including when the listing omitted the tag.
func (wc *workspaceClient) checkBeforeLockRead(ctx context.Context) (workspaceObservation, error) {
	return wc.checkWorkspaceTags(ctx, true)
}

func (wc *workspaceClient) checkWorkspaceTags(ctx context.Context, deferLockRead bool) (workspaceObservation, error) {
	if wc.client.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		return wc.checkLegacyWorkspace(ctx)
	}

	for _, tag := range []string{wc.stateTag, wc.lockTag, wc.unlockedTag, wc.markerTag, wc.versionTagFor(maxStateVersion)} {
		if err := (orasProperties.Reference{Tag: tag}).ValidateTag(); err != nil {
			return workspaceObservation{}, fmt.Errorf("invalid workspace tag: %w", err)
		}
	}
	tags, err := reservedWorkspaceTags(ctx, wc.client.repoClient)
	if err != nil {
		return workspaceObservation{}, err
	}
	obs := workspaceObservation{
		tagsListed:   true,
		reservedTags: tags,
	}
	var identityTags []string
	for _, tag := range tags {
		switch tag {
		case wc.stateTag:
			obs.statePresent = true
		case wc.markerTag:
			obs.markerPresent = true
			continue
		case wc.lockTag:
			if deferLockRead {
				continue
			}
		case wc.unlockedTag:
		default:
			continue
		}
		// Dedup so a listing with repeated tags never launches two
		// goroutines writing obs.stateManifest.
		if !slices.Contains(identityTags, tag) {
			identityTags = append(identityTags, tag)
		}
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(10)
	for _, tag := range identityTags {
		g.Go(func() error {
			manifest, desc, body, err := fetchTagManifestWithBody(gctx, wc.client.repoClient.inner, tag)
			if isNotFound(err) && !isMissingContent(err) {
				// Concurrent deletion: no object remains to inspect.
				return nil
			}
			if err != nil {
				return err
			}
			if err := validateWorkspaceManifest(manifest, tag, wc.stateID); err != nil {
				return err
			}
			// Only the post-callback observation may supply cleanup bytes.
			// The mutable lock itself is always checked separately.
			if tag == wc.unlockedTag && body != nil && wc.update != nil && wc.update.lockDigest != "" && wc.client.ghcrRegistry() {
				if marker, ok := wc.verifiedUnlockMarker(body, desc); ok {
					obs.unlockMarker = &marker
				}
			}
			// Only the state goroutine writes obs.stateManifest; g.Wait
			// orders it before any caller reads the observation.
			if tag == wc.stateTag {
				obs.stateManifest = &manifest
				obs.stateDigest = desc.Digest.String()
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return obs, err
	}
	return obs, nil
}

// A direct GET must carry an independent registry digest. Reads by pinned
// descriptor (including deletion inventories) never use this path.
type directManifestKey struct{}

var errNeedResolve = errors.New("manifest GET requires descriptor resolution")

// fetchTagManifest always goes to the registry. Never cache lock ownership
// between observations, even when both observations expect the same digest.
func fetchTagManifest(ctx context.Context, repo orasRepository, tag string) (ocispec.Manifest, ocispec.Descriptor, error) {
	m, d, _, err := fetchTagManifestWithBody(ctx, repo, tag)
	return m, d, err
}

// Only the digest-verified direct path supplies reusable original bytes.
func fetchTagManifestWithBody(ctx context.Context, repo orasRepository, tag string) (ocispec.Manifest, ocispec.Descriptor, []byte, error) {
	m, d, body, err := tryDirectManifest(ctx, repo, tag)
	if errors.Is(err, errNeedResolve) {
		m, desc, err := resolveAndFetchManifest(ctx, repo, tag)
		return m, desc, nil, err
	}
	return m, d, body, err
}

func tryDirectManifest(ctx context.Context, repo orasRepository, tag string) (ocispec.Manifest, ocispec.Descriptor, []byte, error) {
	data, desc, err := tryDirectManifestBytes(ctx, repo, tag)
	if err != nil {
		return ocispec.Manifest{}, desc, nil, err
	}
	m, err := decodeManifest(data, desc, tag)
	return m, desc, data, err
}

func tryDirectManifestBytes(ctx context.Context, repo orasRepository, tag string) ([]byte, ocispec.Descriptor, error) {
	f, ok := repo.(registry.ReferenceFetcher)
	if !ok {
		return nil, ocispec.Descriptor{}, errNeedResolve
	}

	var (
		data []byte
		desc ocispec.Descriptor
	)
	err := retry(ctx, func(ctx context.Context) error {
		d, rc, err := f.FetchReference(context.WithValue(ctx, directManifestKey{}, true), tag)
		if err != nil {
			return err
		}
		defer func() { _ = rc.Close() }()
		if err := checkManifestDescriptor(d); err != nil {
			return err
		}
		data, err = readManifestBytes(rc, d)
		desc = d
		return err
	})
	// A 404 alone cannot distinguish deletion from missing content.
	if isNotFound(err) {
		err = errNeedResolve
	}
	if err != nil {
		return nil, ocispec.Descriptor{}, err
	}
	return data, desc, nil
}
