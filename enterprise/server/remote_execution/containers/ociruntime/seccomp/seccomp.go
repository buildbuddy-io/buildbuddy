package seccomp

import (
	"encoding/json"
	"fmt"
	"runtime"
	"slices"

	_ "embed"

	"golang.org/x/sys/unix"

	specs "github.com/opencontainers/runtime-spec/specs-go"
)

//go:embed seccomp.json
var defaultProfileJSON []byte

// low32 selects the bits of a syscall argument that the kernel reads when the
// argument is declared as an int. Seccomp compares the whole 64-bit register,
// so a comparison that does not mask the upper bits can be made to disagree
// with the value the kernel goes on to use.
const low32 = 0xFFFFFFFF

// New constructs a seccomp profile from the embedded default and adds an allow
// rule for any additional syscalls configured by the executor operator. The
// configured names are removed from all other rules so that the added allow
// rule is the only rule matching them.
//
// The profile prevents containers from attaching a TCP upper layer protocol
// such as kernel TLS to a socket, see denyTCPULP. Listing setsockopt (and, on
// amd64, socketcall) in additionalSyscalls lifts that restriction.
//
// If disableNewUserNS is true and capabilities does not include CAP_SYS_ADMIN,
// the profile also prevents creating user namespaces, except through syscalls
// listed in additionalSyscalls.
func New(additionalSyscalls, capabilities []string, disableNewUserNS bool) (*specs.LinuxSeccomp, error) {
	// The embedded profile uses Docker's archMap field. OCI expects an
	// architectures list containing the native architecture and its compatible
	// sub-architectures. Select only the entry for this executor's architecture.
	dockerProfile := &struct {
		specs.LinuxSeccomp
		ArchMap []struct {
			Architecture     specs.Arch   `json:"architecture"`
			SubArchitectures []specs.Arch `json:"subArchitectures"`
		} `json:"archMap"`
	}{}
	if err := json.Unmarshal(defaultProfileJSON, dockerProfile); err != nil {
		return nil, fmt.Errorf("parse seccomp profile: %w", err)
	}
	profile := &dockerProfile.LinuxSeccomp
	// These are the native architectures with compatibility entries in the
	// embedded profile. Other architectures retain OCI's native-only default.
	nativeArch, ok := map[string]specs.Arch{
		"amd64":    specs.ArchX86_64,
		"arm64":    specs.ArchAARCH64,
		"mips64":   specs.ArchMIPS64,
		"mips64le": specs.ArchMIPSEL64,
		"s390x":    specs.ArchS390X,
	}[runtime.GOARCH]
	if ok {
		for _, mapping := range dockerProfile.ArchMap {
			if mapping.Architecture == nativeArch {
				profile.Architectures = append([]specs.Arch{mapping.Architecture}, mapping.SubArchitectures...)
				break
			}
		}
	}
	denyTCPULP(profile)
	// To match Docker's behavior, containers with CAP_SYS_ADMIN may create
	// user namespaces.
	if disableNewUserNS && !slices.Contains(capabilities, "CAP_SYS_ADMIN") {
		// The embedded profile allows clone, clone3, and unshare with any
		// arguments. clone3 passes its flags in a struct that seccomp cannot
		// inspect, so we remove it from the allow list. It then gets the
		// default action, which returns ENOSYS, and libc falls back to clone.
		removeSyscalls(profile, []string{"clone", "clone3", "unshare"})
		// Block clone and unshare if CLONE_NEWUSER is passed as an arg since
		// this grants new capabilities within the user namespace.
		for _, name := range []string{"clone", "unshare"} {
			argIndex := uint(0)
			profile.Syscalls = append(profile.Syscalls, specs.LinuxSyscall{
				Names:  []string{name},
				Action: specs.ActAllow,
				Args: []specs.LinuxSeccompArg{{
					Index: argIndex,
					Value: unix.CLONE_NEWUSER,
					Op:    specs.OpMaskedEqual,
				}},
			}, specs.LinuxSyscall{
				Names:    []string{name},
				Action:   specs.ActErrno,
				ErrnoRet: new(uint(unix.EPERM)),
				Args: []specs.LinuxSeccompArg{{
					Index:    argIndex,
					Value:    unix.CLONE_NEWUSER,
					ValueTwo: unix.CLONE_NEWUSER,
					Op:       specs.OpMaskedEqual,
				}},
			})
		}
	}

	if len(additionalSyscalls) == 0 {
		return profile, nil
	}

	names := slices.Clone(additionalSyscalls)
	slices.Sort(names)
	names = slices.Compact(names)

	// Remove the configured names from the existing rules. Runtimes resolve
	// conflicting rules for the same syscall in unspecified ways, so leaving an
	// existing rule in place would make the outcome unpredictable. crun, for
	// one, keeps whichever unconditional rule for a syscall comes first.
	removeSyscalls(profile, names)

	// socketcall has to keep an unconditional rule ahead of every rule for a
	// socket syscall, see denyTCPULP, so when it is allowed it gets a rule of
	// its own at the front. The other names go in one rule at the end.
	if i, ok := slices.BinarySearch(names, "socketcall"); ok {
		names = slices.Delete(names, i, i+1)
		profile.Syscalls = slices.Insert(profile.Syscalls, 0, specs.LinuxSyscall{
			Names:  []string{"socketcall"},
			Action: specs.ActAllow,
		})
	}
	if len(names) > 0 {
		profile.Syscalls = append(profile.Syscalls, specs.LinuxSyscall{
			Names:  names,
			Action: specs.ActAllow,
		})
	}
	return profile, nil
}

// denyTCPULP makes setsockopt(SOL_TCP, TCP_ULP) fail with ENOENT, which is
// what the kernel returns when the requested protocol is not available, so
// software that tries to enable kernel TLS falls back to TLS in userspace.
// Kernel TLS has had bugs that let an unprivileged process overwrite the page
// cache of files it can only read (CVE-2026-145930), and a socket has to go
// through this call before it can reach that code.
//
// io_uring can issue setsockopt by itself since Linux 6.7. The default profile
// does not allow io_uring, but allowing it through additional syscalls reopens
// this path.
func denyTCPULP(profile *specs.LinuxSeccomp) {
	removeSyscalls(profile, []string{"setsockopt"})
	options := []struct {
		index uint
		value uint64
	}{
		{index: 1, value: unix.SOL_TCP},
		{index: 2, value: unix.TCP_ULP},
	}
	deny := specs.LinuxSyscall{
		Names:    []string{"setsockopt"},
		Action:   specs.ActErrno,
		ErrnoRet: new(uint(unix.ENOENT)),
	}
	for _, option := range options {
		deny.Args = append(deny.Args, specs.LinuxSeccompArg{
			Index:    option.index,
			Value:    low32,
			ValueTwo: option.value,
			Op:       specs.OpMaskedEqual,
		})
	}
	profile.Syscalls = append(profile.Syscalls, deny)
	// Allow every other level and option. Seccomp has no masked "not equal"
	// comparison, and a plain one is satisfied by setting bits above the low
	// 32, which the kernel discards. Instead, allow the call when any one of
	// the low 32 bits of either argument differs from the denied value. Those
	// rules match exactly the calls that the deny rule does not.
	for _, option := range options {
		for bit := uint64(1); bit <= low32; bit <<= 1 {
			profile.Syscalls = append(profile.Syscalls, specs.LinuxSyscall{
				Names:  []string{"setsockopt"},
				Action: specs.ActAllow,
				Args: []specs.LinuxSeccompArg{{
					Index:    option.index,
					Value:    bit,
					ValueTwo: bit &^ option.value,
					Op:       specs.OpMaskedEqual,
				}},
			})
		}
	}

	// 32-bit x86 programs can also reach setsockopt through socketcall, which
	// takes its arguments through a pointer that seccomp cannot follow. A
	// 64-bit process can make that call too, so it has to be closed for the
	// rule above to hold.
	//
	// socketcall can only be allowed or denied as a whole. libseccomp turns
	// every rule for a socket syscall into an extra socketcall rule on
	// architectures that have it, replacing the comparison of the first
	// argument and applying the others to socketcall's own arguments. The
	// rules this produces for "socket" contradict each other, and the runtime
	// then fails to build the filter. libseccomp discards the extra rules
	// when socketcall already has an unconditional rule, so this rule is
	// unconditional and comes before all others. Its errno also has to differ
	// from the profile's default, because crun drops rules that repeat the
	// default action.
	//
	// The cost is that 32-bit programs which reach the socket API through
	// socketcall cannot use sockets. That includes ones written in Go and
	// ones linked against a glibc built to support kernels older than 4.3,
	// which is glibc's default.
	//
	// amd64 is the only architecture the bundled runtime is built for that
	// has socketcall: arm64 has it in neither its 64-bit nor its 32-bit ABI.
	// s390x, ppc64le and 32-bit MIPS do have it, and there it is the usual
	// way to reach the socket API, so denying it would break networking
	// outright. A build for one of those would need another way to close
	// this path.
	if runtime.GOARCH == "amd64" {
		removeSyscalls(profile, []string{"socketcall"})
		profile.Syscalls = slices.Insert(profile.Syscalls, 0, specs.LinuxSyscall{
			Names:    []string{"socketcall"},
			Action:   specs.ActErrno,
			ErrnoRet: new(uint(unix.EPERM)),
		})
	}
}

// removeSyscalls removes names from the profile's rules, and drops the rules
// that no longer name any syscall.
func removeSyscalls(profile *specs.LinuxSeccomp, names []string) {
	for i := range profile.Syscalls {
		rule := &profile.Syscalls[i]
		rule.Names = slices.DeleteFunc(rule.Names, func(name string) bool {
			return slices.Contains(names, name)
		})
	}
	profile.Syscalls = slices.DeleteFunc(profile.Syscalls, func(rule specs.LinuxSyscall) bool {
		return len(rule.Names) == 0
	})
}
