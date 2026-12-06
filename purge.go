package orasstate

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// defaultPurgeGracePeriod is how long an untagged version is left alone. It
// covers a writer that is still publishing (tag pushed after the manifest).
const defaultPurgeGracePeriod = 10 * time.Minute

const defaultPurgeVerifyTimeout = 10 * time.Minute

// PurgeOptions controls Purge.
type PurgeOptions struct {
	// Apply performs the deletions. When false (the default) Purge only
	// reports what it would delete.
	Apply bool
	// GracePeriod ignores untagged versions younger than this. Zero means
	// defaultPurgeGracePeriod; negative disables the window.
	GracePeriod time.Duration
	// KeepPerWorkspace is how many history versions to keep per workspace.
	// Non-positive falls back to Config.MaxVersions; when that is also
	// non-positive no history is purged.
	KeepPerWorkspace int
	// VerifyTimeout bounds verification after the deletion phase. A
	// non-positive value uses 10 minutes. The caller's deadline still applies.
	VerifyTimeout time.Duration
}

// PurgeCandidate is a package version Purge selected for deletion.
type PurgeCandidate struct {
	VersionID int64
	Digest    string
	Tags      []string
	Reason    string
}

// PurgeReport describes what Purge found and did.
type PurgeReport struct {
	Candidates []PurgeCandidate
	Deleted    []PurgeCandidate
	Skipped    []string
	KeptTagged int
}

// PurgeVerificationError reports a failure after Purge finished the deletion
// phase. The returned PurgeReport still records confirmed deletions.
type PurgeVerificationError struct {
	// Tag is the tag being verified, or empty if verification failed before
	// any tag was checked (for example a canceled context).
	Tag string
	// Incomplete means a timeout or cancellation interrupted verification.
	Incomplete bool
	// Err is the underlying verification failure.
	Err error
}

func (e *PurgeVerificationError) Error() string {
	switch {
	case e.Incomplete && e.Tag == "":
		return fmt.Sprintf("purge verification incomplete before checking tags: %v", e.Err)
	case e.Incomplete:
		return fmt.Sprintf("purge verification incomplete while checking tag %q: %v", e.Tag, e.Err)
	case e.Tag == "":
		return fmt.Sprintf("purge verification before checking tags: %v", e.Err)
	default:
		return fmt.Sprintf("tag %q is unreadable after purge: %v", e.Tag, e.Err)
	}
}

func (e *PurgeVerificationError) Unwrap() error { return e.Err }

// Purge deletes unused package versions from a ghcr.io repository.
//
// Only ghcr.io needs this: elsewhere the registry supports manifest deletion
// and Put enforces MaxVersions. GHCR cannot delete manifests through the OCI
// API and never prunes history, so unused versions accumulate.
//
// Purge captures one tag inventory and checks it for live locks before any
// deletion, then uses it for both candidate selection and post-deletion
// verification, so a dry run reports exactly what an apply would delete. It
// never removes a version whose digest a tag outside the selection still
// references, and it never removes the last tagged version of the package:
// GHCR rejects that, and a package without tagged versions cannot be
// recovered in place.
//
// When applying, post-deletion verification has its own VerifyTimeout budget.
// The caller's context bounds both phases. If verification fails, Purge returns
// a *PurgeVerificationError along with a report of confirmed deletions.
//
// Writers must be stopped for the duration. Purge refuses to run while a live
// lock is published, but that check is cooperation, not a fence: an OCI tag
// has no compare-and-swap, so a writer that starts after the check can still
// race the deletions.
func (c *Client) Purge(callerCtx context.Context, opts PurgeOptions) (PurgeReport, error) {
	var report PurgeReport
	ctx, cancel := c.opContext(callerCtx)
	defer cancel()

	if !c.ghcrRegistry() {
		return report, fmt.Errorf("purge is only implemented for ghcr.io: other registries support manifest deletion and enforce MaxVersions")
	}
	_, owner, packageName, err := parseGHCRRepository(c.repoClient.repository)
	if err != nil {
		return report, err
	}
	token, err := c.repoClient.accessToken(ctx)
	if err != nil {
		return PurgeReport{}, fmt.Errorf("resolve ghcr api token: %w", err)
	}
	if token == "" {
		return report, fmt.Errorf("purging %s needs a token with delete:packages and package admin", c.repoClient.repository)
	}

	// T₀ is the single inventory: candidate selection and post-deletion
	// verification both read it, so dry run and apply cannot diverge, and
	// verification never re-lists a tag the deletions may have removed.
	inventory, err := c.inventoryCopyTags(ctx, false)
	if err != nil {
		return report, err
	}

	// The lock check reads T₀ instead of listing the repository again, and
	// still runs before any deletion.
	if err := c.rejectLiveLocks(ctx, inventory); err != nil {
		return report, err
	}

	client := c.repoClient.githubAPIClient()
	versions, endpoint, err := listAllGitHubPackageVersions(ctx, client, githubAPIBaseURL, owner, packageName, token)
	if err != nil {
		return report, err
	}

	grace := opts.GracePeriod
	if grace == 0 {
		grace = defaultPurgeGracePeriod
	}
	keep := opts.KeepPerWorkspace
	if keep <= 0 {
		keep = c.config.MaxVersions
	}

	candidates, skipped, keptTagged := purgeCandidates(versions, inventory, keep, grace, time.Now())
	report.Candidates = candidates
	report.Skipped = skipped
	if report.Skipped == nil {
		report.Skipped = []string{}
	}
	report.KeptTagged = keptTagged
	if !opts.Apply {
		return report, nil
	}

	for _, cand := range report.Candidates {
		deleteURL := endpoint + "/versions/" + strconv.FormatInt(cand.VersionID, 10)
		if err := deleteGitHubPackageVersionWithRetry(ctx, client, deleteURL, token); err != nil {
			if isHTTPStatus(err, http.StatusBadRequest) {
				return report, fmt.Errorf("ghcr keeps at least one tagged version per package, so %s cannot be deleted: %w", cand.Digest, err)
			}
			return report, err
		}
		report.Deleted = append(report.Deleted, cand)
	}

	verifyTimeout := opts.VerifyTimeout
	if verifyTimeout <= 0 {
		verifyTimeout = defaultPurgeVerifyTimeout
	}
	verifyCtx, cancelVerify := context.WithTimeout(callerCtx, verifyTimeout)
	defer cancelVerify()
	if err := c.verifySurvivingManifests(verifyCtx, inventory, report.Deleted); err != nil {
		return report, err
	}
	return report, nil
}

// rejectLiveLocks refuses to purge while any workspace holds a lock. A stale
// lock also refuses: retiring it is the caller's decision, not a guess. It
// works from the inventory T₀, so Purge lists the repository only once; a lock
// tag that vanished never reaches here because the inventory itself fails
// closed on it.
func (c *Client) rejectLiveLocks(ctx context.Context, inventory map[string]ocispec.Descriptor) error {
	for _, tag := range slices.Sorted(maps.Keys(inventory)) {
		var id string
		switch {
		case strings.HasPrefix(tag, lockTagPrefix):
			id = strings.TrimPrefix(tag, lockTagPrefix)
		case strings.HasPrefix(tag, unlockedTagPrefix):
			id = strings.TrimPrefix(tag, unlockedTagPrefix)
		default:
			continue
		}
		data, err := copyManifestFromDescriptor(ctx, c.repoClient.inner, inventory[tag])
		if err != nil {
			return err
		}
		if !c.isCopyUnlockMarker(data, id) {
			return fmt.Errorf("repository has a live lock tag %q; unlock or retire it before purging", tag)
		}
	}
	return nil
}

// purgeCandidates selects the versions Purge may delete from the GHCR version
// list plus the tag inventory T₀. The result does not depend on Apply, so a
// dry run reports exactly what an apply would delete.
//
// A metadata-tagged version is eligible only when both views agree: every
// metadata tag is live on its digest in T₀, and every live tag on that digest
// is excess history. Disagreement is reported as a skip, never treated as
// untagged. An untagged version needs no tag in T₀ resolving to its digest and
// must be past the grace window. keep <= 0 disables history selection while
// untagged versions stay eligible. Whatever the selection, the package keeps
// at least one metadata-tagged version: GHCR rejects deleting the last one.
func purgeCandidates(versions []githubPackageVersion, inventory map[string]ocispec.Descriptor, keep int, grace time.Duration, now time.Time) ([]PurgeCandidate, []string, int) {
	// liveTags maps each manifest digest to every T₀ tag pointing at it.
	liveTags := make(map[string][]string, len(inventory))
	for tag, desc := range inventory {
		d := desc.Digest.String()
		liveTags[d] = append(liveTags[d], tag)
	}

	// Excess history comes from the live stver tags in T₀, never from GHCR
	// metadata: metadata can be stale while the registry view is what deletion
	// must respect.
	excess := map[string]bool{}
	if keep > 0 {
		byBase := map[string][]int{}
		for tag := range inventory {
			base, number, ok := splitStateVersionTag(tag)
			if !ok {
				continue
			}
			byBase[base] = append(byBase[base], number)
		}
		for base, numbers := range byBase {
			slices.Sort(numbers)
			// T₀ holds each tag once; compact keeps the cut stable anyway.
			numbers = slices.Compact(numbers)
			for _, n := range numbers[:max(0, len(numbers)-keep)] {
				excess[base+stateVersionTagSeparator+strconv.Itoa(n)] = true
			}
		}
	}

	// A zero UpdatedAt carries no usable age; treat it as past the window so
	// rows without a timestamp stay eligible.
	old := func(v githubPackageVersion) bool {
		return grace < 0 || v.UpdatedAt.IsZero() || now.Sub(v.UpdatedAt) > grace
	}

	var candidates []PurgeCandidate
	var skipped []string
	taggedTotal, taggedCandidates := 0, 0
	for _, v := range versions {
		digest := v.Name
		tags := v.Metadata.Container.Tags

		if len(tags) > 0 {
			taggedTotal++
			// The metadata and registry views must agree before anything else:
			// every metadata tag has to be live on this exact digest.
			var disagree string
			for _, tag := range tags {
				desc, ok := inventory[tag]
				switch {
				case !ok:
					disagree = fmt.Sprintf("%s: registry tags disagree: metadata has %s but the tag no longer exists", digest, tag)
				case desc.Digest.String() != digest:
					disagree = fmt.Sprintf("%s: registry tags disagree: metadata has %s but tag now points at %s", digest, tag, desc.Digest)
				}
				if disagree != "" {
					break
				}
			}
			if disagree != "" {
				skipped = append(skipped, disagree)
				continue
			}
			if keep <= 0 {
				continue // history purge is disabled
			}
			allExcess := true
			for _, tag := range tags {
				if !excess[tag] {
					allExcess = false
					break
				}
			}
			if !allExcess {
				continue // retained history needs no skip reason
			}
			// The metadata tags are excess, but another live tag on the same
			// digest outside the excess set still protects the version.
			var foreign string
			for _, tag := range liveTags[digest] {
				if !excess[tag] {
					foreign = tag
					break
				}
			}
			if foreign != "" {
				skipped = append(skipped, fmt.Sprintf("%s: digest is referenced by a live tag %q outside the excess set", digest, foreign))
				continue
			}
			kept := slices.Clone(tags)
			slices.Sort(kept)
			candidates = append(candidates, PurgeCandidate{
				VersionID: v.ID,
				Digest:    digest,
				Tags:      kept,
				Reason:    fmt.Sprintf("history beyond %d versions", keep),
			})
			taggedCandidates++
			continue
		}

		// Untagged in metadata: only garbage when no tag in T₀ resolves to
		// this digest either, and the grace window has passed.
		if len(liveTags[digest]) > 0 || !old(v) {
			continue
		}
		candidates = append(candidates, PurgeCandidate{
			VersionID: v.ID,
			Digest:    digest,
			Reason:    "untagged version",
		})
	}

	// The package must keep at least one metadata-tagged version: GHCR
	// rejects the deletion that would remove the last one.
	if taggedTotal > 0 && taggedCandidates == taggedTotal {
		for i := len(candidates) - 1; i >= 0; i-- {
			if len(candidates[i].Tags) > 0 {
				kept := candidates[i]
				candidates = slices.Delete(candidates, i, i+1)
				taggedCandidates--
				skipped = append(skipped, fmt.Sprintf("%s: kept as the last tagged version of the package", kept.Digest))
				break
			}
		}
	}
	return candidates, skipped, taggedTotal - taggedCandidates
}

// verifySurvivingManifests re-reads every state, marker and history manifest
// captured in T₀ whose digest no confirmed deletion removed, so a purge that
// broke the repository fails loudly. It never re-lists tags: T₀ is the
// reference, and the tags of a deleted version leave with it.
func (c *Client) verifySurvivingManifests(ctx context.Context, inventory map[string]ocispec.Descriptor, deleted []PurgeCandidate) error {
	failure := func(tag string, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = fmt.Errorf("%w: %w", ctxErr, err)
		}
		var netErr net.Error
		return &PurgeVerificationError{
			Tag: tag,
			Incomplete: errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
				(errors.As(err, &netErr) && netErr.Timeout()),
			Err: err,
		}
	}
	if err := ctx.Err(); err != nil {
		return failure("", err)
	}
	removed := make(map[string]struct{}, len(deleted))
	for _, cand := range deleted {
		removed[cand.Digest] = struct{}{}
	}
	for _, tag := range slices.Sorted(maps.Keys(inventory)) {
		if !strings.HasPrefix(tag, stateTagPrefix) &&
			!strings.HasPrefix(tag, markerTagPrefix) &&
			!strings.HasPrefix(tag, stateVersionTagPrefix) {
			continue
		}
		want := inventory[tag]
		if _, gone := removed[want.Digest.String()]; gone {
			continue // the version deletion took this alias with it
		}
		desc, err := resolveCopyTag(ctx, c.repoClient.inner, tag)
		if err != nil {
			return failure(tag, err)
		}
		if desc.Digest != want.Digest {
			return failure(tag, fmt.Errorf("moved from %s to %s after purge", want.Digest, desc.Digest))
		}
		if _, err := copyManifestFromDescriptor(ctx, c.repoClient.inner, desc); err != nil {
			return failure(tag, err)
		}
	}
	return nil
}

// listAllGitHubPackageVersions reads every version of a package, returning the
// endpoint that answered (organisation first, user second).
func listAllGitHubPackageVersions(ctx context.Context, client *http.Client, baseURL, owner, packageName, token string) ([]githubPackageVersion, string, error) {
	bases := []string{
		githubPackagesURL(baseURL, "orgs", owner, packageName),
		githubPackagesURL(baseURL, "users", owner, packageName),
	}
	var lastErr error
	for _, base := range bases {
		var all []githubPackageVersion
		for page := 1; ; page++ {
			if page > maxGitHubVersionPages {
				return nil, "", fmt.Errorf("github package version paging exceeded the %d-page cap", maxGitHubVersionPages)
			}
			batch, err := listGitHubPackageVersions(ctx, client, base, page, token)
			if err != nil {
				lastErr = err
				all = nil
				break
			}
			all = append(all, batch...)
			if len(batch) < githubVersionsPerPage {
				return all, base, nil
			}
		}
		if lastErr != nil && isHTTPStatus(lastErr, http.StatusNotFound) {
			continue
		}
		if lastErr != nil {
			return nil, "", lastErr
		}
	}
	if lastErr != nil {
		return nil, "", lastErr
	}
	return nil, "", fmt.Errorf("package %s/%s not found", owner, packageName)
}
