package explain

import (
	"bytes"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/proto/spawn_diff"
	"github.com/stretchr/testify/assert"
)

func TestWriteListDiff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		old, new []string
		want     string
	}{
		{
			name: "appended",
			old:  []string{"gcc", "-c", "foo.c"},
			new:  []string{"gcc", "-c", "foo.c", "-DFOO"},
			want: "... -> ... -DFOO",
		},
		{
			name: "prepended",
			old:  []string{"gcc", "-c", "foo.c"},
			new:  []string{"env", "gcc", "-c", "foo.c"},
			want: "... -> env ...",
		},
		{
			name: "inserted",
			old:  []string{"gcc", "-c", "foo.c"},
			new:  []string{"gcc", "-DFOO", "-c", "foo.c"},
			want: "... -> ... -DFOO ...",
		},
		{
			name: "removed",
			old:  []string{"gcc", "-DFOO", "-c", "foo.c"},
			new:  []string{"gcc", "-c", "foo.c"},
			want: "... -DFOO ... -> ...",
		},
		{
			name: "replaced",
			old:  []string{"gcc", "-O0", "-c", "foo.c"},
			new:  []string{"gcc", "-O2", "-g", "-c", "foo.c"},
			want: "... -O0 ... -> ... -O2 -g ...",
		},
		{
			name: "separate changes",
			old:  []string{"gcc", "-O0", "-c", "foo.c", "-o", "foo.o"},
			new:  []string{"gcc", "-O2", "-c", "foo.c", "-o", "bar.o"},
			want: "... -O0 -c foo.c -o foo.o -> ... -O2 -c foo.c -o bar.o",
		},
		{
			name: "all different",
			old:  []string{"gcc", "foo.c"},
			new:  []string{"clang", "bar.c"},
			want: "gcc foo.c -> clang bar.c",
		},
		{
			name: "from empty",
			old:  nil,
			new:  []string{"gcc"},
			want: "(none) -> gcc",
		},
		{
			name: "quoted",
			old:  []string{"sh", "-c", "echo foo"},
			new:  []string{"sh", "-c", "echo 'bar'"},
			want: `... 'echo foo' -> ... 'echo '\''bar'\'''`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			writeListDiff(&buf, &spawn_diff.ListDiff{Old: tc.old, New: tc.new})
			assert.Equal(t, "    "+tc.want+"\n", buf.String())
		})
	}
}
