package seccomp

import (
	"encoding/json"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	specs "github.com/opencontainers/runtime-spec/specs-go"
)

// rulesFor returns the profile's rules that name the given syscall, in order.
func rulesFor(profile *specs.LinuxSeccomp, name string) []specs.LinuxSyscall {
	var rules []specs.LinuxSyscall
	for _, rule := range profile.Syscalls {
		if slices.Contains(rule.Names, name) {
			rules = append(rules, rule)
		}
	}
	return rules
}

// matchingRules returns the rules for the named syscall whose argument
// comparisons all hold for the given argument values.
func matchingRules(t *testing.T, profile *specs.LinuxSeccomp, name string, args ...uint64) []specs.LinuxSyscall {
	t.Helper()
	var matching []specs.LinuxSyscall
	for _, rule := range rulesFor(profile, name) {
		matches := true
		for _, arg := range rule.Args {
			require.Less(t, int(arg.Index), len(args))
			value := args[arg.Index]
			switch arg.Op {
			case specs.OpMaskedEqual:
				matches = matches && value&arg.Value == arg.ValueTwo
			case specs.OpEqualTo:
				matches = matches && value == arg.Value
			case specs.OpNotEqual:
				matches = matches && value != arg.Value
			default:
				require.FailNow(t, "unsupported comparison", "%s", arg.Op)
			}
		}
		if matches {
			matching = append(matching, rule)
		}
	}
	return matching
}

func TestNew_Default(t *testing.T) {
	want := &specs.LinuxSeccomp{}
	require.NoError(t, json.Unmarshal(defaultProfileJSON, want))

	// New replaces the default rules for these syscalls, see denyTCPULP. The
	// rules it puts in their place are asserted separately.
	replaced := []string{"setsockopt"}
	if runtime.GOARCH == "amd64" {
		replaced = append(replaced, "socketcall")
	}
	removeSyscalls(want, replaced)

	got, err := New(nil, nil, false)
	require.NoError(t, err)
	removeSyscalls(got, replaced)
	// Architecture conversion is asserted separately. All other fields must
	// retain the existing OCI decoding behavior.
	got.Architectures = nil
	assert.Equal(t, want, got)
}

func TestNew_DeniesTCPULP(t *testing.T) {
	// Values around the denied ones, including every value that differs from
	// them in a single low bit, and values that only differ above the low 32
	// bits, which the kernel discards.
	valuesAround := func(denied uint64) []uint64 {
		values := []uint64{0, 1, denied, denied | 1<<32, denied | 0xFFFFFFFF<<32, 1 << 32, unix.SOL_SOCKET, unix.SOL_TLS}
		for bit := range 32 {
			values = append(values, denied^1<<bit)
		}
		return values
	}
	for _, disableNewUserNS := range []bool{false, true} {
		profile, err := New(nil, nil, disableNewUserNS)
		require.NoError(t, err)
		for _, level := range valuesAround(unix.SOL_TCP) {
			for _, optname := range valuesAround(unix.TCP_ULP) {
				rules := matchingRules(t, profile, "setsockopt", 0, level, optname)
				require.NotEmpty(t, rules, "level=%#x optname=%#x", level, optname)
				if uint32(level) == unix.SOL_TCP && uint32(optname) == unix.TCP_ULP {
					require.Len(t, rules, 1, "level=%#x optname=%#x", level, optname)
					assert.Equal(t, specs.ActErrno, rules[0].Action)
					require.NotNil(t, rules[0].ErrnoRet)
					assert.Equal(t, uint(unix.ENOENT), *rules[0].ErrnoRet)
					continue
				}
				for _, rule := range rules {
					assert.Equal(t, specs.ActAllow, rule.Action, "level=%#x optname=%#x", level, optname)
				}
			}
		}
	}
}

func TestNew_DeniesSocketcall(t *testing.T) {
	profile, err := New(nil, nil, false)
	require.NoError(t, err)
	rules := rulesFor(profile, "socketcall")
	require.Len(t, rules, 1)
	assert.Empty(t, rules[0].Args)
	if runtime.GOARCH != "amd64" {
		assert.Equal(t, specs.ActAllow, rules[0].Action)
		return
	}
	// The rule has to be unconditional, come before every rule that filters
	// a socket syscall by argument, and use an errno other than the default
	// one. See denyTCPULP.
	assert.Equal(t, []string{"socketcall"}, profile.Syscalls[0].Names)
	assert.Equal(t, specs.ActErrno, rules[0].Action)
	require.NotNil(t, rules[0].ErrnoRet)
	assert.Equal(t, uint(unix.EPERM), *rules[0].ErrnoRet)
	require.NotNil(t, profile.DefaultErrnoRet)
	assert.NotEqual(t, *profile.DefaultErrnoRet, *rules[0].ErrnoRet)
}

func TestNew_AdditionalSyscallsLiftTCPULPRestriction(t *testing.T) {
	profile, err := New([]string{"setsockopt", "socketcall"}, nil, false)
	require.NoError(t, err)
	for _, name := range []string{"setsockopt", "socketcall"} {
		rules := rulesFor(profile, name)
		require.Len(t, rules, 1, "expected exactly one rule for %q", name)
		assert.Equal(t, specs.ActAllow, rules[0].Action)
		assert.Empty(t, rules[0].Args)
	}
	// socketcall gets a rule of its own at the front, and the other names
	// go in one rule at the end.
	assert.Equal(t, []string{"socketcall"}, profile.Syscalls[0].Names)
	assert.Equal(t, []string{"setsockopt"}, profile.Syscalls[len(profile.Syscalls)-1].Names)
}

func TestNew_SocketcallRulePrecedesSocketSyscallRules(t *testing.T) {
	// On architectures that have socketcall, libseccomp turns each rule for a
	// socket syscall into an extra socketcall rule. That is only safe when
	// socketcall already has an unconditional rule by then, whichever
	// syscalls the operator allows. See denyTCPULP.
	socketSyscalls := []string{
		"accept", "accept4", "bind", "connect", "getpeername", "getsockname",
		"getsockopt", "listen", "recv", "recvfrom", "recvmmsg", "recvmsg",
		"send", "sendmmsg", "sendmsg", "sendto", "setsockopt", "shutdown",
		"socket", "socketpair",
	}
	for _, additionalSyscalls := range [][]string{
		nil,
		{"setsockopt"},
		{"socket", "bind"},
		{"socketcall"},
		{"setsockopt", "socketcall"},
		{"io_uring_setup", "socketcall", "userfaultfd"},
	} {
		for _, disableNewUserNS := range []bool{false, true} {
			profile, err := New(additionalSyscalls, nil, disableNewUserNS)
			require.NoError(t, err)
			socketcallIndex := slices.IndexFunc(profile.Syscalls, func(rule specs.LinuxSyscall) bool {
				return slices.Contains(rule.Names, "socketcall")
			})
			require.NotEqual(t, -1, socketcallIndex, "additional syscalls %v", additionalSyscalls)
			require.Len(t, rulesFor(profile, "socketcall"), 1, "additional syscalls %v", additionalSyscalls)
			assert.Empty(t, profile.Syscalls[socketcallIndex].Args, "additional syscalls %v", additionalSyscalls)
			firstSocketRule := slices.IndexFunc(profile.Syscalls, func(rule specs.LinuxSyscall) bool {
				return slices.ContainsFunc(rule.Names, func(name string) bool {
					return slices.Contains(socketSyscalls, name)
				})
			})
			require.NotEqual(t, -1, firstSocketRule)
			assert.LessOrEqual(t, socketcallIndex, firstSocketRule, "additional syscalls %v", additionalSyscalls)
			if runtime.GOARCH == "amd64" {
				wantAction := specs.ActErrno
				if slices.Contains(additionalSyscalls, "socketcall") {
					wantAction = specs.ActAllow
				}
				assert.Equal(t, 0, socketcallIndex, "additional syscalls %v", additionalSyscalls)
				assert.Equal(t, wantAction, profile.Syscalls[0].Action, "additional syscalls %v", additionalSyscalls)
			}
		}
	}
}

func TestNew_DefaultArchitectures(t *testing.T) {
	wantByGoArch := map[string][]specs.Arch{
		"amd64":    {specs.ArchX86_64, specs.ArchX86, specs.ArchX32},
		"arm64":    {specs.ArchAARCH64, specs.ArchARM},
		"mips64":   {specs.ArchMIPS64, specs.ArchMIPS, specs.ArchMIPS64N32},
		"mips64le": {specs.ArchMIPSEL64, specs.ArchMIPSEL, specs.ArchMIPSEL64N32},
		"s390x":    {specs.ArchS390X, specs.ArchS390},
	}
	want, ok := wantByGoArch[runtime.GOARCH]
	if !ok {
		t.Skipf("embedded profile has no compatibility architectures for %s", runtime.GOARCH)
	}
	for _, additionalSyscalls := range [][]string{nil, {"userfaultfd"}} {
		profile, err := New(additionalSyscalls, nil, false)
		require.NoError(t, err)
		assert.Equal(t, want, profile.Architectures)
	}
}

func TestNew_AdditionalSyscalls(t *testing.T) {
	additionalSyscalls := []string{
		"io_uring_setup",
		"io_uring_enter",
		"io_uring_register",
		"io_uring_setup",
	}
	profile, err := New(additionalSyscalls, nil, false)
	require.NoError(t, err)

	wantNames := []string{
		"io_uring_enter",
		"io_uring_register",
		"io_uring_setup",
	}
	matchingRules := 0
	for _, rule := range profile.Syscalls {
		for _, name := range rule.Names {
			if !strings.HasPrefix(name, "io_uring_") {
				continue
			}
			matchingRules++
			assert.Equal(t, specs.ActAllow, rule.Action)
			assert.Empty(t, rule.Args)
			assert.Equal(t, wantNames, rule.Names)
			break
		}
	}
	assert.Equal(t, 1, matchingRules)
	assert.Equal(t, []string{
		"io_uring_setup",
		"io_uring_enter",
		"io_uring_register",
		"io_uring_setup",
	}, additionalSyscalls)
}

func TestNew_AdditionalSyscallsOverrideDefaultDenyRules(t *testing.T) {
	// The default profile has deny rules covering userfaultfd and setns.
	// userfaultfd's only matching rule is a deny. setns appears in three
	// rules: the default allow list, then a cap-conditional allow and a
	// cap-conditional deny whose conditions are dropped when parsing the JSON
	// into specs.LinuxSeccomp.
	defaultProfile, err := New(nil, nil, false)
	require.NoError(t, err)
	for _, name := range []string{"userfaultfd", "setns"} {
		denyRules := 0
		for _, rule := range defaultProfile.Syscalls {
			if slices.Contains(rule.Names, name) && rule.Action == specs.ActErrno {
				denyRules++
			}
		}
		require.GreaterOrEqual(t, denyRules, 1, "expected a default deny rule for %q", name)
	}

	// Allow both syscalls. Expect the added allow rule to become the only
	// rule matching them. Keeping the default rules in place would leave the
	// outcome to runtime-specific conflict resolution. crun keeps whichever
	// rule for a syscall comes first, so userfaultfd would stay denied.
	// setns exercises removing a name that appears in several rules,
	// including allow rules that precede its deny rule.
	profile, err := New([]string{"userfaultfd", "setns"}, nil, false)
	require.NoError(t, err)
	for _, name := range []string{"userfaultfd", "setns"} {
		var matchingRules []specs.LinuxSyscall
		for _, rule := range profile.Syscalls {
			if slices.Contains(rule.Names, name) {
				matchingRules = append(matchingRules, rule)
			}
		}
		require.Len(t, matchingRules, 1, "expected exactly one rule for %q", name)
		assert.Equal(t, specs.ActAllow, matchingRules[0].Action)
		assert.Empty(t, matchingRules[0].Args)
	}

	// Expect syscalls that share a default rule with the configured names to
	// remain denied. The default rule denying userfaultfd also denies
	// vmsplice.
	var vmspliceActions []specs.LinuxSeccompAction
	for _, rule := range profile.Syscalls {
		if slices.Contains(rule.Names, "vmsplice") {
			vmspliceActions = append(vmspliceActions, rule.Action)
		}
	}
	assert.Equal(t, []specs.LinuxSeccompAction{specs.ActErrno}, vmspliceActions)
}
