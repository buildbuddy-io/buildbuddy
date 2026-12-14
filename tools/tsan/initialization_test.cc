#if !__has_feature(thread_sanitizer)
#error "This test must be compiled with ThreadSanitizer enabled"
#endif

#include <spawn.h>
#include <sys/utsname.h>
#include <sys/wait.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>

extern char **environ;

namespace {

constexpr int kAttemptCount = 100;
constexpr int kMaxMmapRndBits = 30;

std::string ReadFile(const char *path) {
  std::ifstream input(path);
  std::string value;
  std::getline(input, value);
  return input || input.eof() ? value : "unavailable";
}

std::string ReadSeccompMode() {
  std::ifstream status("/proc/self/status");
  std::string line;
  while (std::getline(status, line)) {
    if (line.rfind("Seccomp:", 0) == 0) {
      return line.substr(std::strlen("Seccomp:"));
    }
  }
  return "unavailable";
}

bool ValidateMmapRndBits(const std::string &value) {
  if (value == "unavailable") {
    std::cerr << "vm.mmap_rnd_bits must be readable" << '\n';
    return false;
  }

  int mmap_rnd_bits;
  const auto [end, error] =
      std::from_chars(value.data(), value.data() + value.size(), mmap_rnd_bits);
  if (error != std::errc() || end != value.data() + value.size()) {
    std::cerr << "could not parse vm.mmap_rnd_bits value: " << value << '\n';
    return false;
  }
  if (mmap_rnd_bits > kMaxMmapRndBits) {
    std::cerr << "vm.mmap_rnd_bits must be at most " << kMaxMmapRndBits
              << ", got " << mmap_rnd_bits << '\n';
    return false;
  }
  return true;
}

int RunChild(const char *executable, int attempt) {
  pid_t pid;
  char child_argument[] = "--child";
  char *child_argv[] = {const_cast<char *>(executable), child_argument,
                        nullptr};
  const int spawn_result =
      posix_spawn(&pid, executable, nullptr, nullptr, child_argv, environ);
  if (spawn_result != 0) {
    std::cerr << "attempt " << attempt
              << " could not start: " << std::strerror(spawn_result) << '\n';
    return 1;
  }

  int status;
  while (waitpid(pid, &status, 0) == -1) {
    if (errno == EINTR) {
      continue;
    }
    std::cerr << "attempt " << attempt
              << " could not be observed: " << std::strerror(errno) << '\n';
    return 1;
  }

  if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
    return 0;
  }
  if (WIFSIGNALED(status)) {
    std::cerr << "attempt " << attempt << " terminated by signal "
              << WTERMSIG(status) << '\n';
  } else if (WIFEXITED(status)) {
    std::cerr << "attempt " << attempt << " exited with status "
              << WEXITSTATUS(status) << '\n';
  } else {
    std::cerr << "attempt " << attempt << " returned wait status " << status
              << '\n';
  }
  return 1;
}

} // namespace

int main(int argc, char **argv) {
  if (argc == 2 && std::strcmp(argv[1], "--child") == 0) {
    return 0;
  }

  struct utsname kernel = {};
  if (uname(&kernel) == 0) {
    std::cout << "kernel=" << kernel.release
              << " architecture=" << kernel.machine << '\n';
  }
  const std::string mmap_rnd_bits = ReadFile("/proc/sys/vm/mmap_rnd_bits");
  std::cout << "vm.mmap_rnd_bits=" << mmap_rnd_bits << '\n';
  std::cout << "vm.mmap_rnd_compat_bits="
            << ReadFile("/proc/sys/vm/mmap_rnd_compat_bits") << '\n';
  std::cout << "kernel.randomize_va_space="
            << ReadFile("/proc/sys/kernel/randomize_va_space") << '\n';
  std::cout << "seccomp=" << ReadSeccompMode() << '\n';
  std::cout << "clang=" << __clang_major__ << '.' << __clang_minor__ << '.'
            << __clang_patchlevel__ << " attempts=" << kAttemptCount << '\n';

  if (!ValidateMmapRndBits(mmap_rnd_bits)) {
    return 1;
  }

  for (int attempt = 1; attempt <= kAttemptCount; ++attempt) {
    if (RunChild(argv[0], attempt) != 0) {
      return 1;
    }
  }
  return 0;
}
