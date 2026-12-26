// Package reclaim provides a deliberately demand-driven IYUU binding release.
// It never runs implicitly from discovery. A caller must provide a byte
// demand, and mutation still requires --apply.
package reclaim

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util"
)

type options struct {
	Apply          bool
	Demand         string
	MaxBindings    int
	SiteFloorCount int
	ReaddAfter     time.Duration
	LogicalOnly    bool
}

var cli = options{MaxBindings: 8, SiteFloorCount: 1, ReaddAfter: 24 * time.Hour}

var command = &cobra.Command{
	Use:         "reclaim {client}",
	Short:       "Detach low-value IYUU bindings only for an explicit space demand",
	Annotations: map[string]string{"cobra-prompt-dynamic-suggestions": "iyuu.reclaim"},
	Args:        cobra.ExactArgs(1),
	RunE:        run,
}

func init() {
	f := command.Flags()
	f.StringVar(&cli.Demand, "demand", "", "Required physical space, for example 5GiB")
	f.BoolVar(&cli.Apply, "apply", false, "Apply the bounded detach plan; default is preview")
	f.IntVar(&cli.MaxBindings, "max-bindings", 8, "Maximum IYUU bindings detached in one run")
	f.IntVar(&cli.SiteFloorCount, "site-floor-count", 1, "Minimum active IYUU bindings retained per site")
	f.DurationVar(&cli.ReaddAfter, "readd-after", 24*time.Hour, "Suppress automatic re-addition after detach")
	f.BoolVar(&cli.LogicalOnly, "logical-only", false, "Allow detaching a binding while preserving shared files; does not satisfy physical demand")
	iyuu.Command.AddCommand(command)
}

type candidate struct {
	binding    iyuu.Binding
	bindings   []iyuu.Binding
	torrent    *client.Torrent
	freeBytes  int64
	shared     bool
	valueScore float64
	siteCounts map[string]int
}

func run(c *cobra.Command, args []string) error {
	if cli.Demand == "" {
		return fmt.Errorf("--demand is required")
	}
	demand, err := util.RAMInBytes(cli.Demand)
	if err != nil || demand <= 0 {
		return fmt.Errorf("invalid --demand")
	}
	if cli.MaxBindings < 1 || cli.SiteFloorCount < 0 || cli.ReaddAfter < 0 {
		return fmt.Errorf("invalid reclaim limits")
	}
	name := args[0]
	ci, err := client.CreateClient(name)
	if err != nil {
		return fmt.Errorf("client initialization failed: %w", err)
	}
	if ci.GetClientConfig() == nil {
		return fmt.Errorf("client configuration unavailable")
	}
	ctx := c.Context()
	lock, err := config.LockConfigDirFileContext(ctx, fmt.Sprintf(config.CLIENT_LOCK_FILE, name), 200*time.Millisecond)
	if err != nil {
		return fmt.Errorf("client lock unavailable: %w", err)
	}
	defer lock.Unlock()
	ci.PurgeCache()
	torrents, err := ci.GetTorrents("", "", true)
	if err != nil {
		return fmt.Errorf("read client inventory: %w", err)
	}
	bindings, err := iyuu.ListBindings(ctx, name, iyuu.BindingActive, iyuu.BindingDrain)
	if err != nil {
		return fmt.Errorf("read IYUU bindings: %w", err)
	}
	candidates, err := buildCandidates(ci, torrents, bindings, cli.SiteFloorCount, cli.LogicalOnly)
	if err != nil {
		return err
	}
	selected := selectCandidatesWithFloor(candidates, demand, cli.MaxBindings, cli.SiteFloorCount)
	if len(selected) == 0 {
		return fmt.Errorf("no safe IYUU bindings can satisfy the requested demand")
	}
	var selectedBytes int64
	for _, item := range selected {
		selectedBytes += item.freeBytes
		fmt.Fprintf(c.OutOrStdout(), "Candidate sites=%s hash=%s size=%s score=%.3f shared=%t bindings=%d\n",
			bindingSites(item.bindings), item.binding.LocalInfoHash, util.BytesSize(float64(item.torrent.Size)), item.valueScore, item.shared, len(item.bindings))
	}
	fmt.Fprintf(c.OutOrStdout(), "Planned physical release=%s requested=%s apply=%t\n",
		util.BytesSize(float64(selectedBytes)), util.BytesSize(float64(demand)), cli.Apply)
	if !cli.Apply {
		return nil
	}
	now := time.Now().Unix()
	readdAfter := now + int64(cli.ReaddAfter/time.Second)
	for _, item := range selected {
		for _, binding := range item.bindings {
			if err := iyuu.MarkBindingDrain(ctx, name, binding.SiteName, binding.LocalInfoHash,
				"demand-driven IYUU reclaim", now, readdAfter); err != nil {
				return fmt.Errorf("mark binding drain %s: %w", binding.Key, err)
			}
		}
		current, err := client.ReadTorrentFresh(ci, item.binding.LocalInfoHash)
		if err != nil || current == nil {
			return fmt.Errorf("refresh reclaim target %s: %w", item.binding.LocalInfoHash, err)
		}
		if current.Category != "_iyuu" || !current.HasTag(client.XseedPendingTag) && !current.HasTag("_xseed") || current.Downloaded != 0 || !current.IsFullComplete() ||
			!hasExactBindingSiteTags(current, item.bindings) {
			return fmt.Errorf("reclaim target %s changed or is not a complete zero-download IYUU binding", current.InfoHash)
		}
		deleteFiles := item.freeBytes > 0
		if err := ci.DeleteTorrents([]string{current.InfoHash}, deleteFiles); err != nil {
			return fmt.Errorf("detach IYUU binding %s: %w", current.InfoHash, err)
		}
		ci.PurgeCache()
		gone, err := client.ReadTorrentFresh(ci, current.InfoHash)
		if err != nil {
			return fmt.Errorf("confirm detached IYUU binding %s: %w", current.InfoHash, err)
		}
		if gone != nil {
			return fmt.Errorf("detachment of IYUU binding %s is unconfirmed", current.InfoHash)
		}
		state := iyuu.BindingPreserved
		if deleteFiles {
			state = iyuu.BindingReclaimed
		}
		for _, binding := range item.bindings {
			if err := iyuu.MarkBindingDetached(ctx, name, binding.SiteName, binding.LocalInfoHash,
				state, "demand-driven IYUU reclaim", now, readdAfter); err != nil {
				return fmt.Errorf("record detached IYUU binding %s: %w", binding.Key, err)
			}
		}
		fmt.Fprintf(c.OutOrStdout(), "Detached sites=%s hash=%s files=%t\n", bindingSites(item.bindings), item.binding.LocalInfoHash, deleteFiles)
	}
	return nil
}

func buildCandidates(ci client.Client, torrents []*client.Torrent, bindings []iyuu.Binding, floor int, logicalOnly bool) ([]candidate, error) {
	byHash := make(map[string]*client.Torrent, len(torrents))
	for _, t := range torrents {
		if t != nil && t.InfoHash != "" {
			byHash[t.InfoHash] = t
		}
	}
	counts := map[string]int{}
	for _, b := range bindings {
		if b.State == iyuu.BindingActive || b.State == iyuu.BindingDrain {
			counts[b.SiteName]++
		}
	}
	byHashBindings := map[string][]iyuu.Binding{}
	for _, b := range bindings {
		byHashBindings[b.LocalInfoHash] = append(byHashBindings[b.LocalInfoHash], b)
	}
	result := make([]candidate, 0, len(byHashBindings))
	for hash, grouped := range byHashBindings {
		eligible := true
		for _, b := range grouped {
			if b.HardObligation || counts[b.SiteName] <= floor {
				eligible = false
				break
			}
		}
		if !eligible {
			continue
		}
		t := byHash[hash]
		if t == nil || t.Category != "_iyuu" || !t.HasTag("_xseed") || t.Downloaded != 0 || !t.IsFullComplete() || t.ContentPath == "" || t.IsBrushProtected() ||
			!hasExactBindingSiteTags(t, grouped) {
			continue
		}
		shared, err := ci.GetTorrentsByContentPath(t.ContentPath)
		if err != nil {
			return nil, fmt.Errorf("inspect IYUU asset %s: %w", hash, err)
		}
		isShared := false
		for _, other := range shared {
			if other != nil && other.InfoHash != t.InfoHash {
				isShared = true
				break
			}
		}
		if isShared && !logicalOnly {
			continue
		}
		free := t.Size
		if isShared {
			free = 0
		}
		score := grouped[0].ValueScore
		siteCounts := map[string]int{}
		for _, b := range grouped {
			siteCounts[b.SiteName] = counts[b.SiteName]
			if b.ValueScore < score {
				score = b.ValueScore
			}
		}
		result = append(result, candidate{binding: grouped[0], bindings: grouped, torrent: t, freeBytes: free, shared: isShared, valueScore: score, siteCounts: siteCounts})
	}
	return result, nil
}

func selectCandidates(candidates []candidate, demand int64, maxBindings int) []candidate {
	return selectCandidatesWithFloor(candidates, demand, maxBindings, 0)
}

func selectCandidatesWithFloor(candidates []candidate, demand int64, maxBindings, floor int) []candidate {
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].valueScore != candidates[j].valueScore {
			return candidates[i].valueScore < candidates[j].valueScore
		}
		if candidates[i].freeBytes != candidates[j].freeBytes {
			return candidates[i].freeBytes < candidates[j].freeBytes
		}
		return candidates[i].binding.Key < candidates[j].binding.Key
	})
	selected := make([]candidate, 0, maxBindings)
	selectedBySite := map[string]int{}
	usedBindings := 0
	var total int64
	for _, item := range candidates {
		if usedBindings+len(item.bindings) > maxBindings || total >= demand {
			break
		}
		if item.freeBytes == 0 && total < demand {
			continue
		}
		canUse := true
		for _, binding := range item.bindings {
			if item.siteCounts != nil && item.siteCounts[binding.SiteName]-selectedBySite[binding.SiteName]-1 < floor {
				canUse = false
				break
			}
		}
		if !canUse {
			continue
		}
		selected = append(selected, item)
		usedBindings += len(item.bindings)
		for _, binding := range item.bindings {
			selectedBySite[binding.SiteName]++
		}
		total += item.freeBytes
	}
	if total < demand {
		return nil
	}
	return selected
}

func bindingSites(bindings []iyuu.Binding) string {
	seen := map[string]bool{}
	var names []string
	for _, binding := range bindings {
		if binding.SiteName != "" && !seen[binding.SiteName] {
			seen[binding.SiteName] = true
			names = append(names, binding.SiteName)
		}
	}
	sort.Strings(names)
	return fmt.Sprint(names)
}

// hasExactBindingSiteTags prevents a stale or incomplete local binding ledger
// from turning an unrecorded site tag into a physical file deletion. Every
// site tag on the live qB task must have a matching active/drain binding, and
// every binding selected for the task must still be represented on the task.
func hasExactBindingSiteTags(torrent *client.Torrent, bindings []iyuu.Binding) bool {
	if torrent == nil {
		return false
	}
	expected := map[string]bool{}
	for _, binding := range bindings {
		name := strings.TrimSpace(binding.SiteName)
		if name != "" && name != "_all" {
			expected[name] = true
		}
	}
	actual := map[string]bool{}
	for _, tag := range torrent.Tags {
		name, ok := strings.CutPrefix(strings.TrimSpace(tag), "site:")
		name = strings.TrimSpace(name)
		if ok && name != "" && name != "_all" {
			actual[name] = true
		}
	}
	if len(actual) != len(expected) {
		return false
	}
	for name := range expected {
		if !actual[name] {
			return false
		}
	}
	return true
}
