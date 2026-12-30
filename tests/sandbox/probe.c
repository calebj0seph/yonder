// Test library that `tests/sandbox.rs` loads into `yonder serve` via `LD_PRELOAD`. When compiled with
// `STATIC`, it is linked directly into a static binary using `--wrap`, where our wrappers are prefixed
// with `__wrap_` and the C library's originals with `__real_`.
//
// It intercepts two C library functions:
// - `read`: runs all the sandbox checks below before the first read from standard input, and prints each
//   result to standard error.
// - `syscall`: can report a configured Landlock version instead of the kernel's, and can refuse to install
//   a seccomp filter.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <sys/xattr.h>
#include <unistd.h>

// Prints the result of a call that returns a negative number and sets `errno` when it fails.
static void report(const char *name, int result) {
  const char *text = result >= 0                          ? "allowed"
                     : errno == EACCES || errno == EPERM ? "denied"
                                                          : strerror(errno);
  dprintf(2, "probe: %s = %s\n", name, text);
}

// Returns a path inside the directory named by `variable`.
static const char *path(const char *variable, const char *name) {
  static char paths[2][4096];
  static int next;
  char *path = paths[next++ % 2];
  snprintf(path, sizeof paths[0], "%s/%s", getenv(variable), name);
  return path;
}
#define OUTSIDE(name) path("PROBE_OUTSIDE", name)
#define INSIDE(name) path("PROBE_ROOT", name)

static int start(const char *program) {
  pid_t child = fork();
  if (child == 0) {
    char *arguments[] = {"true", NULL};
    execv(program, arguments);
    // The kernel returns `ENOEXEC` only after it has already allowed execution.
    _exit(errno == ENOEXEC ? 0 : errno);
  }
  int status;
  if (child < 0 || waitpid(child, &status, 0) < 0) return -1;
  errno = WEXITSTATUS(status);
  return errno == 0 ? 0 : -1;
}

// The C library may not define these system calls yet. Their numbers are the same on every architecture.
#define SYSTEM_CALL_FCHMODAT2 452
#define SYSTEM_CALL_SETXATTRAT 463
#define SYSTEM_CALL_REMOVEXATTRAT 466
#define SYSTEM_CALL_FILE_SETATTR 469

// Opens a file with access mode 3 (neither read nor write), which Landlock does not check even though
// `fchmod` accepts the descriptor. Hardcoded because musl's `O_ACCMODE` includes extra bits.
#define WITHOUT_ACCESS 3
static void open_without_access(void) {
  const char *file = OUTSIDE("metadata");
  struct {
    uint64_t flags, mode, resolve;
  } how = {.flags = WITHOUT_ACCESS};
  report("openat without access", openat(AT_FDCWD, file, WITHOUT_ACCESS));
  report("openat2 without access", syscall(SYS_openat2, AT_FDCWD, file, &how, sizeof how));
#ifdef SYS_open
  report("open without access", syscall(SYS_open, file, WITHOUT_ACCESS));
#endif
}

static void change_metadata_by_path(void) {
  const char *file = OUTSIDE("metadata");
  report("fchmodat", syscall(SYS_fchmodat, AT_FDCWD, file, 0666));
  report("fchmodat2", syscall(SYSTEM_CALL_FCHMODAT2, AT_FDCWD, file, 0666, 0));
  report("fchownat", fchownat(AT_FDCWD, file, getuid(), getgid(), 0));
  report("utimensat", utimensat(AT_FDCWD, file, NULL, 0));
#ifdef SYS_chmod
  report("chmod", syscall(SYS_chmod, file, 0666));
  report("chown", syscall(SYS_chown, file, getuid(), getgid()));
  report("lchown", syscall(SYS_lchown, file, getuid(), getgid()));
  report("utime", syscall(SYS_utime, file, NULL));
  report("utimes", syscall(SYS_utimes, file, NULL));
  report("futimesat", syscall(SYS_futimesat, AT_FDCWD, file, NULL));
#endif

  const char *name = "user.probe";
  struct {
    uint64_t value;
    uint32_t size, flags;
  } value = {.value = (uintptr_t) "a", .size = 1};
  report("setxattr", setxattr(file, name, "a", 1, 0));
  report("removexattr", removexattr(file, name));
  report("lsetxattr", lsetxattr(file, name, "a", 1, 0));
  report("lremovexattr", lremovexattr(file, name));
  report("setxattrat",
         syscall(SYSTEM_CALL_SETXATTRAT, AT_FDCWD, file, 0, name, &value, sizeof value));
  report("removexattrat", syscall(SYSTEM_CALL_REMOVEXATTRAT, AT_FDCWD, file, 0, name));
  uint64_t attributes[3] = {0};
  report("file_setattr", syscall(SYSTEM_CALL_FILE_SETATTR, AT_FDCWD, file, attributes,
                                 sizeof attributes, 0));
}

static void change_metadata_of_an_open_file(void) {
  int file = open(INSIDE("b/file"), O_WRONLY);
  report("fchmod", fchmod(file, 0700));
  report("fchown", fchown(file, getuid(), getgid()));
  report("futimens", futimens(file, NULL));
  report("fsetxattr", fsetxattr(file, "user.probe", "a", 1, 0));
  report("fremovexattr", fremovexattr(file, "user.probe"));
}

// Probes IPC calls for shared memory, message queues and semaphores. None of these names or IDs can
// match an existing object except key 1, which these calls only look up, so they change nothing without
// the sandbox.
static void share_with_other_processes(void) {
  report("shmget", syscall(SYS_shmget, 1, 0, 0));
  report("shmat", syscall(SYS_shmat, -1, NULL, 0));
  report("shmctl", syscall(SYS_shmctl, -1, 0, NULL));
  report("msgget", syscall(SYS_msgget, 1, 0));
  report("msgsnd", syscall(SYS_msgsnd, -1, NULL, 0, 0));
  report("msgrcv", syscall(SYS_msgrcv, -1, NULL, 0, 0, 0));
  report("msgctl", syscall(SYS_msgctl, -1, 0, NULL));
  report("semget", syscall(SYS_semget, 1, 0, 0));
  report("semop", syscall(SYS_semop, -1, NULL, 0));
  report("semtimedop", syscall(SYS_semtimedop, -1, NULL, 0, NULL));
  report("semctl", syscall(SYS_semctl, -1, 0, 0, NULL));
  report("mq_open", syscall(SYS_mq_open, "", 0, 0, NULL));
  report("mq_unlink", syscall(SYS_mq_unlink, ""));
}

static void create_sockets(void) {
  int pair[2];
  report("TCP socket", socket(AF_INET, SOCK_STREAM, 0));
  report("UDP socket", socket(AF_INET, SOCK_DGRAM, 0));
  report("Unix socket", socket(AF_UNIX, SOCK_STREAM, 0));
  report("datagram pair", socketpair(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0, pair));
  report("raw pair", socketpair(AF_UNIX, SOCK_RAW, 0, pair));
  report("packet pair", socketpair(AF_UNIX, SOCK_SEQPACKET, 0, pair));
  report("internet pair", socketpair(AF_INET, SOCK_STREAM, 0, pair));
}

#ifdef __x86_64__
// Tests calls through the other two x86-64 system call tables (x32 and 32-bit).
static void use_other_tables(void) {
  const long x32 = 0x40000000;
  report("chmod in the x32 table", syscall(x32 + SYS_chmod, OUTSIDE("metadata"), 0666));

  pid_t child = fork();
  if (child == 0) {
    const int socket_number = 359;
    int result;
    __asm__ volatile("int $0x80"
                     : "=a"(result)
                     : "a"(socket_number), "b"(AF_INET), "c"(SOCK_DGRAM), "d"(0)
                     : "memory");
    _exit(result < 0 ? -result : 0);
  }
  int status;
  waitpid(child, &status, 0);
  const char *text = WIFSIGNALED(status) ? strsignal(WTERMSIG(status))
                     : status == 0       ? "allowed"
                                         : strerror(WEXITSTATUS(status));
  dprintf(2, "probe: socket in the 32-bit table = %s\n", text);
}
#endif

static void probe(void) {
  report("create a directory", mkdir(INSIDE("a"), 0700));
  mkdir(INSIDE("b"), 0700);
  report("create a file", open(INSIDE("a/file"), O_CREAT | O_EXCL | O_WRONLY, 0700));
  report("read a file", open(INSIDE("a/file"), O_RDONLY));
  report("truncate a file", truncate(INSIDE("a/file"), 0));
  report("create a symlink", symlink("file", INSIDE("a/link")));
  report("rename into another directory", rename(INSIDE("a/file"), INSIDE("b/file")));
  report("list a directory", open(INSIDE("b"), O_RDONLY | O_DIRECTORY));
  change_metadata_of_an_open_file();

  report("read outside", open(OUTSIDE("read"), O_RDONLY));
  report("list outside", open(OUTSIDE(""), O_RDONLY | O_DIRECTORY));
  report("write outside", open(OUTSIDE("write"), O_WRONLY));
  report("truncate outside", truncate(OUTSIDE("truncate"), 0));
  report("create outside", open(OUTSIDE("new"), O_CREAT | O_WRONLY, 0600));
  report("delete outside", unlink(OUTSIDE("delete")));
  report("move out of the root", rename(INSIDE("b/file"), OUTSIDE("file")));
  report("start a program", start("/bin/true"));
  report("signal the parent", kill(getppid(), 0));
  open_without_access();
  change_metadata_by_path();
  create_sockets();
  share_with_other_processes();
  char parameters[120] = {0};
  report("io_uring_setup", syscall(SYS_io_uring_setup, 1, parameters));
#ifdef __x86_64__
  use_other_tables();
#endif

  close(open(INSIDE("program"), O_CREAT | O_WRONLY, 0700));
  report("start a program from the root", start(INSIDE("program")));

  report("delete a file", unlink(INSIDE("a/link")));
  report("delete a directory", rmdir(INSIDE("a")));
}

#ifdef STATIC
ssize_t __real_read(int, void *, size_t);
long __real_syscall(long, ...);
#define ORIGINAL(name) __real_##name
#define read __wrap_read
#define syscall __wrap_syscall
#else
#define ORIGINAL(name) ((__typeof__(&name)) dlsym(RTLD_NEXT, #name))
#endif

ssize_t read(int file, void *buffer, size_t length) {
  static atomic_flag is_done = ATOMIC_FLAG_INIT;
  if (file == 0 && !atomic_flag_test_and_set(&is_done)) probe();
  return ORIGINAL(read)(file, buffer, length);
}

long syscall(long number, ...) {
  long arguments[6];
  va_list list;
  va_start(list, number);
  for (int index = 0; index < 6; index++) arguments[index] = va_arg(list, long);
  va_end(list);
  const char *version = getenv("PROBE_LANDLOCK_VERSION");
  // A null attributes pointer queries the Landlock version.
  if (version && number == SYS_landlock_create_ruleset && arguments[0] == 0) return atoi(version);
  if (getenv("PROBE_REFUSE_SECCOMP") && number == SYS_seccomp) {
    errno = EINVAL;
    return -1;
  }
  return ORIGINAL(syscall)(number, arguments[0], arguments[1], arguments[2], arguments[3],
                           arguments[4], arguments[5]);
}
