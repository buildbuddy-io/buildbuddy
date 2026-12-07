package content_addressable_storage_server

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/directory_size"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/cockroachdb/pebble"

	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

// Benchmarks splitTree's counting step on tree cache write inputs sampled
// from local GetTree replay workloads. Run with:
//
//	SPLITTREE_WORKLOADS=<workload dir>[,<workload dir>...]
//	SPLITTREE_REQUESTS=<requests per workload, evenly spaced> (default 300)
//	SPLITTREE_RATE=<fraction of level>=1 directory visits to sample> (default 0.005)

type splitSample struct {
	root  *capb.DirectoryWithDigest
	cache *capb.TreeCache
	hasNM bool
}

type wlRequest struct {
	DigestFunction string `json:"digest_function"`
	RootDigest     struct {
		Hash string `json:"hash"`
		Size int64  `json:"size"`
	} `json:"root_digest"`
}

type sampler struct {
	db    *pebble.DB
	df    repb.DigestFunction_Value
	dirs  map[string]*capb.DirectoryWithDigest
	rate  float64
	reqID int
	out   []*splitSample
}

func (s *sampler) get(hash string, size int64) (*capb.DirectoryWithDigest, error) {
	if d, ok := s.dirs[hash]; ok {
		return d, nil
	}
	buf, closer, err := s.db.Get([]byte("d/" + hash))
	if err != nil {
		return nil, fmt.Errorf("dir %s: %w", hash, err)
	}
	dir := &repb.Directory{}
	err = proto.Unmarshal(buf, dir)
	closer.Close()
	if err != nil {
		return nil, err
	}
	d := &capb.DirectoryWithDigest{
		Directory:    dir,
		ResourceName: &rspb.ResourceName{Digest: &repb.Digest{Hash: hash, SizeBytes: size}, DigestFunction: s.df},
	}
	s.dirs[hash] = d
	return d, nil
}

// descendants returns d's subtree in the order GetTree's fetch builds a tree
// cache entry: d, then each non-leaf child's subtree, then the leaf children.
// Repeated subtrees appear once per occurrence.
func (s *sampler) descendants(d *capb.DirectoryWithDigest) ([]*capb.DirectoryWithDigest, error) {
	out := []*capb.DirectoryWithDigest{d}
	var leaves []*capb.DirectoryWithDigest
	for _, c := range d.GetDirectory().GetDirectories() {
		if digest.IsEmptyHash(c.GetDigest(), s.df) {
			continue
		}
		cd, err := s.get(c.GetDigest().GetHash(), c.GetDigest().GetSizeBytes())
		if err != nil {
			return nil, err
		}
		if len(cd.GetDirectory().GetDirectories()) == 0 {
			leaves = append(leaves, cd)
			continue
		}
		sub, err := s.descendants(cd)
		if err != nil {
			return nil, err
		}
		out = append(out, sub...)
	}
	return append(out, leaves...), nil
}

func (s *sampler) roll(path string) bool {
	h := fnv.New64a()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(s.reqID))
	h.Write(b[:])
	h.Write([]byte(path))
	return float64(h.Sum64()%1_000_000)/1_000_000 < s.rate
}

// walk visits the tree like GetTree does (every path, repeats included) and
// samples level >= 1 visits as tree cache writes.
func (s *sampler) walk(d *capb.DirectoryWithDigest, path string, level int) error {
	if level >= 1 && s.roll(path) {
		desc, err := s.descendants(d)
		if err != nil {
			return err
		}
		if len(desc) >= 3 {
			s.out = append(s.out, &splitSample{root: d, cache: &capb.TreeCache{Children: desc}, hasNM: hasNodeModules(desc)})
		}
	}
	for _, c := range d.GetDirectory().GetDirectories() {
		if digest.IsEmptyHash(c.GetDigest(), s.df) {
			continue
		}
		cd, err := s.get(c.GetDigest().GetHash(), c.GetDigest().GetSizeBytes())
		if err != nil {
			return err
		}
		if err := s.walk(cd, path+"/"+c.GetName(), level+1); err != nil {
			return err
		}
	}
	return nil
}

func hasNodeModules(dirs []*capb.DirectoryWithDigest) bool {
	for _, d := range dirs {
		for _, c := range d.GetDirectory().GetDirectories() {
			if c.GetName() == "node_modules" {
				return true
			}
		}
	}
	return false
}

func loadSamples(tb testing.TB) []*splitSample {
	wls := os.Getenv("SPLITTREE_WORKLOADS")
	if wls == "" {
		tb.Skip("SPLITTREE_WORKLOADS not set")
	}
	nReq := 300
	if v := os.Getenv("SPLITTREE_REQUESTS"); v != "" {
		nReq, _ = strconv.Atoi(v)
	}
	rate := 0.005
	if v := os.Getenv("SPLITTREE_RATE"); v != "" {
		rate, _ = strconv.ParseFloat(v, 64)
	}
	var all []*splitSample
	for wl := range strings.SplitSeq(wls, ",") {
		var m struct {
			BlobsDir string `json:"blobs_dir"`
		}
		mb, err := os.ReadFile(filepath.Join(wl, "manifest.json"))
		if err != nil {
			tb.Fatal(err)
		}
		if err := json.Unmarshal(mb, &m); err != nil {
			tb.Fatal(err)
		}
		if m.BlobsDir == "" {
			m.BlobsDir = "blobs"
		}
		db, err := pebble.Open(filepath.Join(wl, m.BlobsDir), &pebble.Options{ReadOnly: true})
		if err != nil {
			tb.Fatal(err)
		}
		rb, err := os.ReadFile(filepath.Join(wl, "requests.jsonl"))
		if err != nil {
			tb.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(rb)), "\n")
		step := max(1, len(lines)/nReq)
		s := &sampler{db: db, dirs: map[string]*capb.DirectoryWithDigest{}, rate: rate}
		missing := 0
		for i := 0; i < len(lines); i += step {
			var r wlRequest
			if err := json.Unmarshal([]byte(lines[i]), &r); err != nil {
				tb.Fatal(err)
			}
			s.df = repb.DigestFunction_SHA256
			if r.DigestFunction != "" {
				s.df = repb.DigestFunction_Value(repb.DigestFunction_Value_value[strings.ToUpper(r.DigestFunction)])
			}
			s.reqID = i
			before := len(s.out)
			root, err := s.get(r.RootDigest.Hash, r.RootDigest.Size)
			if err == nil {
				err = s.walk(root, "", 0)
			}
			if err != nil {
				s.out = s.out[:before]
				missing++
			}
		}
		db.Close()
		tb.Logf("%s: %d samples (%d requests skipped for missing dirs)", wl, len(s.out), missing)
		all = append(all, s.out...)
	}
	return all
}

type countFn func(rootDir *capb.DirectoryWithDigest, cache *capb.TreeCache, allDigests map[string]*capb.DirectoryWithDigest) FileCountHelper

type zeroCounter struct{}

func (zeroCounter) GetChildCount(string) int64 { return 0 }

func fullCounter(rootDir *capb.DirectoryWithDigest, cache *capb.TreeCache, _ map[string]*capb.DirectoryWithDigest) FileCountHelper {
	counter := directory_size.NewDirectorySizeCounter(rootDir.GetResourceName().GetDigestFunction())
	for _, child := range cache.GetChildren() {
		rn := child.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			continue
		}
		counter.AddDirWithDigest(rn.GetDigest(), child.GetDirectory())
	}
	return counter
}

func skipIfNoNodeModules(rootDir *capb.DirectoryWithDigest, cache *capb.TreeCache, allDigests map[string]*capb.DirectoryWithDigest) FileCountHelper {
	for _, child := range cache.GetChildren() {
		for _, c := range child.GetDirectory().GetDirectories() {
			if c.GetName() == "node_modules" {
				return fullCounter(rootDir, cache, allDigests)
			}
		}
	}
	return zeroCounter{}
}

// lazyCounter counts a subtree only when asked, memoized by digest. With
// limit > 0, counts saturate at limit: enough to compare against the split
// threshold.
type lazyCounter struct {
	all   map[string]*capb.DirectoryWithDigest
	memo  map[string]int64
	limit int64
}

func (l *lazyCounter) GetChildCount(hash string) int64 {
	if n, ok := l.memo[hash]; ok {
		return n
	}
	d, ok := l.all[hash]
	if !ok {
		return 0
	}
	df := d.GetResourceName().GetDigestFunction()
	n := int64(len(d.GetDirectory().GetFiles()))
	for _, c := range d.GetDirectory().GetDirectories() {
		n++
		if l.limit > 0 && n >= l.limit {
			break
		}
		if !digest.IsEmptyHash(c.GetDigest(), df) {
			n += l.GetChildCount(c.GetDigest().GetHash())
		}
		if l.limit > 0 && n >= l.limit {
			break
		}
	}
	if l.limit > 0 && n > l.limit {
		n = l.limit
	}
	if l.memo == nil {
		l.memo = make(map[string]int64)
	}
	l.memo[hash] = n
	return n
}

// precomputedCounts stands in for counts carried up from the fetch: free at
// split time. Keyed by the sample's root.
var precomputedCounts = map[*capb.DirectoryWithDigest]FileCountHelper{}

func precomputed(rootDir *capb.DirectoryWithDigest, _ *capb.TreeCache, _ map[string]*capb.DirectoryWithDigest) FileCountHelper {
	return precomputedCounts[rootDir]
}

func lazy(_ *capb.DirectoryWithDigest, _ *capb.TreeCache, allDigests map[string]*capb.DirectoryWithDigest) FileCountHelper {
	return &lazyCounter{all: allDigests}
}

func lazyCapped(_ *capb.DirectoryWithDigest, _ *capb.TreeCache, allDigests map[string]*capb.DirectoryWithDigest) FileCountHelper {
	return &lazyCounter{all: allDigests, limit: int64(*treeCacheSplittingMinSize) + 1}
}

// splitTreeWith is splitTree with the counter swappable.
func splitTreeWith(rootDir *capb.DirectoryWithDigest, cache *capb.TreeCache, newCounter countFn) (*capb.TreeCache, []*capb.TreeCache, error) {
	allDigests := make(map[string]*capb.DirectoryWithDigest, len(cache.GetChildren()))
	for _, child := range cache.GetChildren() {
		rn := child.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			continue
		}
		allDigests[rn.GetDigest().GetHash()] = child
	}
	counter := newCounter(rootDir, cache, allDigests)

	rootTree := &capb.TreeCache{Children: []*capb.DirectoryWithDigest{rootDir}}
	childTrees := make([]*capb.TreeCache, 0)
	var traverse func(current *capb.DirectoryWithDigest, name string) error
	traverse = func(current *capb.DirectoryWithDigest, name string) error {
		if isEligibleForSplitting(current, name, counter) {
			childTree, err := makeTreeCacheFromSubtree(current, allDigests)
			if err != nil {
				return err
			}
			childTrees = append(childTrees, childTree)
			return nil
		}
		rn := current.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			return nil
		}
		rootTree.Children = append(rootTree.Children, current)
		for _, c := range current.GetDirectory().GetDirectories() {
			if digest.IsEmptyHash(c.GetDigest(), current.GetResourceName().GetDigestFunction()) {
				continue
			}
			childDir, ok := allDigests[c.GetDigest().GetHash()]
			if !ok {
				return fmt.Errorf("incomplete subtree")
			}
			if err := traverse(childDir, c.GetName()); err != nil {
				return err
			}
		}
		return nil
	}
	for _, c := range rootDir.GetDirectory().GetDirectories() {
		if digest.IsEmptyHash(c.GetDigest(), rootDir.GetResourceName().GetDigestFunction()) {
			continue
		}
		childDir, ok := allDigests[c.GetDigest().GetHash()]
		if !ok {
			return nil, nil, fmt.Errorf("incomplete subtree")
		}
		if err := traverse(childDir, c.GetName()); err != nil {
			return nil, nil, err
		}
	}
	return rootTree, childTrees, nil
}

var variants = []struct {
	name string
	fn   countFn
}{
	{"counter", fullCounter},
	{"skip_if_no_node_modules", skipIfNoNodeModules},
	{"lazy", lazy},
	{"lazy_capped", lazyCapped},
	{"precomputed", precomputed},
}

func splitShape(root *capb.TreeCache, children []*capb.TreeCache, err error) string {
	if err != nil {
		return "err"
	}
	s := fmt.Sprintf("%d", len(root.GetChildren()))
	for _, c := range children {
		s += fmt.Sprintf(",%d", len(c.GetChildren()))
	}
	return s
}

func BenchmarkSplitTree(b *testing.B) {
	samples := loadSamples(b)
	subsets := map[string][]*splitSample{"all": samples}
	dirs := map[string]int{}
	splits := 0
	for _, s := range samples {
		k := "without_node_modules"
		if s.hasNM {
			k = "with_node_modules"
		}
		subsets[k] = append(subsets[k], s)
		dirs[k] += len(s.cache.GetChildren())
		pc := &lazyCounter{all: map[string]*capb.DirectoryWithDigest{}}
		for _, c := range s.cache.GetChildren() {
			pc.all[c.GetResourceName().GetDigest().GetHash()] = c
		}
		for _, c := range s.cache.GetChildren() {
			pc.GetChildCount(c.GetResourceName().GetDigest().GetHash())
		}
		precomputedCounts[s.root] = pc
		want := splitShape(splitTree(s.root, s.cache))
		if _, c, _ := splitTree(s.root, s.cache); len(c) > 0 {
			splits++
		}
		for _, v := range variants {
			if got := splitShape(splitTreeWith(s.root, s.cache, v.fn)); got != want {
				b.Fatalf("%s: split %s, splitTree gives %s", v.name, got, want)
			}
		}
	}
	b.Logf("samples: %d with node_modules (%d dirs), %d without (%d dirs); %d split",
		len(subsets["with_node_modules"]), dirs["with_node_modules"],
		len(subsets["without_node_modules"]), dirs["without_node_modules"], splits)

	for _, subset := range []string{"all", "with_node_modules", "without_node_modules"} {
		ss := subsets[subset]
		b.Run(subset+"/splitTree", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for _, s := range ss {
					splitTree(s.root, s.cache)
				}
			}
		})
		for _, v := range variants {
			b.Run(subset+"/"+v.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					for _, s := range ss {
						splitTreeWith(s.root, s.cache, v.fn)
					}
				}
			})
		}
	}
}

// TestNestedNodeModules reports how often node_modules directories nest
// inside other node_modules directories in sampled tree cache writes.
func TestNestedNodeModules(t *testing.T) {
	samples := loadSamples(t)
	var withNM, nested, bigOuterNested int
	for _, s := range samples {
		if !s.hasNM {
			continue
		}
		withNM++
		all := map[string]*capb.DirectoryWithDigest{}
		for _, c := range s.cache.GetChildren() {
			all[c.GetResourceName().GetDigest().GetHash()] = c
		}
		lc := &lazyCounter{all: all}
		foundNested, foundBig := false, false
		var walk func(d *capb.DirectoryWithDigest, inNM, inBigNM bool, seen map[string]bool)
		walk = func(d *capb.DirectoryWithDigest, inNM, inBigNM bool, seen map[string]bool) {
			for _, c := range d.GetDirectory().GetDirectories() {
				cd, ok := all[c.GetDigest().GetHash()]
				if !ok {
					continue
				}
				key := c.GetDigest().GetHash() + fmt.Sprint(inNM, inBigNM, c.GetName() == "node_modules")
				if seen[key] {
					continue
				}
				seen[key] = true
				nm := c.GetName() == "node_modules"
				if nm && inNM {
					foundNested = true
				}
				if nm && inBigNM {
					foundBig = true
				}
				big := nm && lc.GetChildCount(c.GetDigest().GetHash()) > int64(*treeCacheSplittingMinSize)
				walk(cd, inNM || nm, inBigNM || big, seen)
			}
		}
		walk(s.root, false, false, map[string]bool{})
		if foundNested {
			nested++
		}
		if foundBig {
			bigOuterNested++
		}
	}
	t.Logf("writes with node_modules: %d; with nested node_modules: %d; with node_modules nested inside a splittable (>%d) node_modules: %d",
		withNM, nested, *treeCacheSplittingMinSize, bigOuterNested)
}
