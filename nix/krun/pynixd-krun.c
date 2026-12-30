/*
 * pynixd-krun: one build guest, in this process (nixidae/nixidae#1186).
 *
 *   pynixd-krun --init FILE --cpus N --memory MIB [--dax-window BYTES] [--negative-timeout MS]
 *               [--ro DIR:ALLOWLIST]... [--rw DIR]... [--rw-allow DIR:ALLOWLIST]...
 *               [--disk IMAGE:DIR]... [--vsock-fd N:SOCKET]... [--vsock-listen PATH:SOCKET]...
 *               [--net FD:ADDRESS/PREFIX:GATEWAY:MTU] [--cgroup DIR] [--usage PATH]
 *               [--kernel IMAGE] [--rosetta DIR] [--tso]
 *               --cwd DIR --status PATH --exit PATH [--uid N --gid N] [--socket-owner UID:GID]
 *               -- COMMAND [ARG]...
 *
 * The guest boots libkrunfw's kernel, or the raw arm64 Image --kernel names:
 * on macOS libkrun finds no libkrunfw, a Linux library. The root holds only --init (as
 * /init), its configuration and the mount points. Each --ro and --rw share is
 * mounted at its host path, in the order given, so a path means the same on
 * both sides. A --ro share shows the guest only what its allowlist names, one
 * store path per line, and maps its files through a DAX window of
 * --dax-window bytes: the guest's page cache holds no copy of them. The guest
 * caches a lookup on it that finds nothing for --negative-timeout milliseconds
 * (none by default): a share whose names never change while the guest runs. A
 * --rw-allow share is writable and shows only what its allowlist names; above
 * a listed path the guest can change nothing. It gives the guest one file of a
 * directory, which virtio-fs cannot share alone. A --disk is a raw XFS image
 * the init mounts at DIR after the shares, with no flush reaching the host: a
 * build directory need not outlive a crash.
 *
 * Each SOCKET is a host Unix socket this process connects to when the guest
 * connects to its vsock port, relative to this process's working directory:
 * sun_path holds 108 bytes. COMMAND gets a connection to a --vsock-fd SOCKET as
 * its file descriptor N. The init listens at a --vsock-listen PATH, a path in
 * the guest, and joins each connection to a new one to its SOCKET. The vsock
 * device carries nothing else: no TSI, so the guest has no network through it.
 *
 * --net gives the guest eth0, a virtio-net NIC on FD, a connected stream
 * socket passt serves. The init sets ADDRESS/PREFIX, the MTU and the default
 * route through GATEWAY; IPv6 comes from passt's router advertisements.
 * Without --net the guest has lo alone.
 *
 * The init runs COMMAND in --cwd, a directory on a share, as --uid and --gid (this process's own by default),
 * the owners the shares show. A --vsock-listen socket belongs to --socket-owner (the command's ids by
 * default): a command that runs as root gives the build user its socket. The init opens --status as the
 * command's file descriptor 3, and writes how COMMAND ended to --exit. Both are paths in the guest, on a --rw share.
 * The guest's console is this process's stdout. libkrun takes the process
 * over, and the guest's reset ends it. PYNIXD_KRUN_LOG_LEVEL is libkrun's log
 * level: 0 off to 5 trace, errors by default. PYNIXD_KRUN_CMDLINE goes on the
 * end of the kernel's command line ("loglevel=7" shows the boot).
 *
 * The VMM ends with _exit, so nothing in it can report what it used. With
 * --usage, this process forks the VMM, reaps it with wait4 and writes its
 * rusage to PATH, in the shape of pynixd's usage.json, then exits as the VMM
 * did. The VMM joins the cgroup DIR first, when given, and dies with this
 * process: through PR_SET_PDEATHSIG on Linux, through a kqueue on the parent
 * on macOS, which has no such signal.
 *
 * macOS only: --rosetta shares DIR, Apple's RosettaLinux directory, as the
 * Rosetta share libkrun answers Rosetta's ioctls on, and the init registers
 * its rosetta as the x86_64 ELF handler. --tso runs the vCPUs in the TSO
 * memory model, which x86_64 code under Rosetta needs.
 */

#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#ifdef __linux__
#include <linux/audit.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <stddef.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#else
#include <pthread.h>
#include <sys/event.h>
#endif
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <libkrun.h>

#define MAX_SHARES 16
#define MAX_DISKS 4
#define MAX_DIRS 512
#define MAX_PORTS 8
#define FIRST_PORT 1024
/* Where the init mounts the Rosetta share; the binfmt handler it registers names this directory. */
#define ROSETTA_DIR "run/rosetta"

/*
 * Receive offloads only, as vivarium's launcher takes them
 * (vivarium/pkgs/krun-launch/vivarium-krun.c): without a GUEST_TSO feature the
 * driver posts 1518-byte receive buffers and drops passt's 65520-byte frames.
 */
#define VIRTIO_NET_F_GUEST_CSUM 1
#define VIRTIO_NET_F_GUEST_TSO4 7
#define VIRTIO_NET_F_GUEST_TSO6 8
#define NET_FEATURES ((1u << VIRTIO_NET_F_GUEST_CSUM) | (1u << VIRTIO_NET_F_GUEST_TSO4) | (1u << VIRTIO_NET_F_GUEST_TSO6))

static bool push_to_stderr(void *userdata, KrunStr s)
{
    (void)userdata;
    fwrite(s.data, 1, s.len, stderr);
    return true;
}

static const KrunPushStrVtable stderr_writer_vtable = KRUN_VTABLE(KrunPushStrVtable, .drop = NULL, .push = push_to_stderr);
static KrunVtableHandle stderr_writer = KRUN_TEMP_OBJ(KRUN_PUSH_STR_TYPE_TAG, &stderr_writer_vtable, NULL);

#define CHECK(call)                                       \
    err = NULL;                                           \
    call;                                                 \
    if (err) {                                            \
        fprintf(stderr, "pynixd-krun: %s: ", #call);      \
        krun_error_message(err, &stderr_writer);          \
        fputc('\n', stderr);                              \
        return 1;                                         \
    }

struct disk {
    const char *image;
    const char *dir;
};

/* fd >= 0: the command's descriptor; else listen at guest_path. */
struct port {
    int fd;
    const char *guest_path;
    const char *socket;
};

struct share {
    const char *dir;
    const char *allowlist; /* NULL for a writable share that shows everything */
    bool writable;
};

static const char *dirs[MAX_DIRS];
static int ndirs;

static bool parse_long(const char *text, long min, long max, long *out)
{
    char *end;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno || *end != '\0' || end == text || value < min || value > max)
        return false;
    *out = value;
    return true;
}

static void usage(void)
{
    fprintf(stderr, "usage: pynixd-krun --init FILE --cpus N --memory MIB [--dax-window BYTES] [--negative-timeout MS]\n"
                    "                   [--ro DIR:ALLOWLIST]... [--rw DIR]... [--rw-allow DIR:ALLOWLIST]...\n"
                    "                   [--disk IMAGE:DIR]... [--vsock-fd N:SOCKET]... [--vsock-listen PATH:SOCKET]...\n"
                    "                   [--net FD:ADDRESS/PREFIX:GATEWAY:MTU] [--cgroup DIR] [--usage PATH]\n"
                    "                   [--kernel IMAGE] [--rosetta DIR] [--tso]\n"
                    "                   --cwd DIR --status PATH --exit PATH [--uid N --gid N] [--socket-owner UID:GID]\n"
                    "                   -- COMMAND [ARG]...\n");
}

static int join_cgroup(const char *dir)
{
    char path[4096];
    snprintf(path, sizeof path, "%s/cgroup.procs", dir);
    int fd = open(path, O_WRONLY | O_CLOEXEC);
    /* "0" is the writer itself. */
    if (fd < 0 || write(fd, "0", 1) != 1) {
        fprintf(stderr, "pynixd-krun: cannot join the cgroup %s: %s\n", dir, strerror(errno));
        if (fd >= 0)
            close(fd);
        return 1;
    }
    close(fd);
    return 0;
}

static long long microseconds(struct timeval t)
{
    return (long long)t.tv_sec * 1000000 + t.tv_usec;
}

#ifdef __linux__
#define MAXRSS_UNIT 1024
#else
#define MAXRSS_UNIT 1
#endif

/* Linux counts ru_maxrss in KiB, macOS in bytes; both count ru_inblock and ru_oublock in 512-byte units. */
static int supervise(pid_t vmm, const char *usage_path)
{
    int status;
    struct rusage ru;
    while (wait4(vmm, &status, 0, &ru) < 0) {
        if (errno != EINTR) {
            perror("pynixd-krun: wait4");
            return 1;
        }
    }
    FILE *f = fopen(usage_path, "w");
    if (f == NULL) {
        fprintf(stderr, "pynixd-krun: cannot write %s: %s\n", usage_path, strerror(errno));
    } else {
        fprintf(f,
                "{\"source\": \"rusage\", \"cpu_user_us\": %lld, \"cpu_system_us\": %lld, "
                "\"peak_memory_bytes\": %lld, \"io_read_bytes\": %lld, \"io_write_bytes\": %lld}\n",
                microseconds(ru.ru_utime), microseconds(ru.ru_stime), (long long)ru.ru_maxrss * MAXRSS_UNIT,
                (long long)ru.ru_inblock * 512, (long long)ru.ru_oublock * 512);
        fclose(f);
    }
    return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}

#ifndef __linux__
static void *watch_parent(void *arg)
{
    pid_t parent = (pid_t)(intptr_t)arg;
    struct kevent change, event;
    EV_SET(&change, parent, EVFILT_PROC, EV_ADD | EV_ONESHOT, NOTE_EXIT, 0, NULL);
    /* It returns at the parent's exit, or at once on an error: ESRCH when the parent is gone already. */
    int kq = kqueue();
    if (kq >= 0)
        kevent(kq, &change, 1, &event, 1, NULL);
    _exit(1);
}
#endif

#ifdef __linux__
#if defined(__x86_64__)
#define OWN_ARCH AUDIT_ARCH_X86_64
#elif defined(__aarch64__)
#define OWN_ARCH AUDIT_ARCH_AARCH64
#endif
/* The low half of argument N: both architectures are little-endian. */
#define LOAD_ARG(n) BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, args[n]))
#define RETURN(action) BPF_STMT(BPF_RET | BPF_K, action)
/* The next statements, up to the first return, are for call NR alone. */
#define ON_CALL(nr, length) BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, nr, 0, length)
#define REFUSE_SETID(nr, arg)                                    \
    ON_CALL(nr, 4), LOAD_ARG(arg),                               \
        BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, S_ISUID | S_ISGID, 0, 1), \
        RETURN(SECCOMP_RET_ERRNO | EPERM), RETURN(SECCOMP_RET_ALLOW)
/*
 * What no request of the guest makes this process do on a share: make a file
 * setuid or setgid, give it a capability or another extended attribute, or
 * make a device. As root this process would leave such a file on the host,
 * where the 0700 of the build's directories is the guest's to change. Nix's
 * own filter refuses a builder the same (`linux-derivation-builder.cc:58`),
 * but it runs in the guest, and a guest's kernel need not keep it.
 *
 * It names the calls libkrun makes for a request, and does not contain a
 * guest that runs code in this process. A thread inherits the filter, so this
 * comes before the first call of libkrun.
 */
static int filter_requests(void)
{
    struct sock_filter filter[] = {
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, arch)),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, OWN_ARCH, 1, 0),
        RETURN(SECCOMP_RET_KILL_PROCESS),
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
        REFUSE_SETID(SYS_fchmod, 1),
        REFUSE_SETID(SYS_fchmodat, 2),
        REFUSE_SETID(SYS_mkdirat, 2),
        /* The mode counts only with O_CREAT, and other opens leave the register as it is. */
        ON_CALL(SYS_openat, 6),
        LOAD_ARG(2),
        BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, O_CREAT, 0, 3),
        LOAD_ARG(3),
        BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, S_ISUID | S_ISGID, 0, 1),
        RETURN(SECCOMP_RET_ERRNO | EPERM),
        RETURN(SECCOMP_RET_ALLOW),
        /* A whiteout of overlayfs is the device 0:0. */
        ON_CALL(SYS_mknodat, 10),
        LOAD_ARG(2),
        BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, S_ISUID | S_ISGID, 7, 0),
        BPF_STMT(BPF_ALU | BPF_AND | BPF_K, S_IFMT),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, S_IFBLK, 5, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, S_IFCHR, 1, 0),
        RETURN(SECCOMP_RET_ALLOW),
        LOAD_ARG(3),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, 0, 0, 1),
        RETURN(SECCOMP_RET_ALLOW),
        RETURN(SECCOMP_RET_ERRNO | EPERM),
        ON_CALL(SYS_fsetxattr, 1),
        RETURN(SECCOMP_RET_ERRNO | EOPNOTSUPP),
        ON_CALL(SYS_lsetxattr, 1),
        RETURN(SECCOMP_RET_ERRNO | EOPNOTSUPP),
        ON_CALL(SYS_setxattr, 1),
        RETURN(SECCOMP_RET_ERRNO | EOPNOTSUPP),
        RETURN(SECCOMP_RET_ALLOW),
    };
    struct sock_fprog program = {.len = sizeof filter / sizeof *filter, .filter = filter};
    return prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) || prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &program);
}
#endif

/* The VMM, a child of this process, ends when this process does. */
static int die_with(pid_t parent)
{
#ifdef __linux__
    return prctl(PR_SET_PDEATHSIG, SIGKILL) != 0 || getppid() != parent;
#else
    pthread_t thread;
    return pthread_create(&thread, NULL, watch_parent, (void *)(intptr_t)parent) != 0 || getppid() != parent;
#endif
}

static char *slurp(const char *path, size_t *len)
{
    FILE *f = fopen(path, "rb");
    if (f == NULL)
        return NULL;
    fseek(f, 0, SEEK_END);
    long size = ftell(f);
    rewind(f);
    char *data = malloc(size > 0 ? (size_t)size : 1);
    *len = fread(data, 1, (size_t)size, f);
    fclose(f);
    return *len == (size_t)size ? data : NULL;
}

/* Every directory above and at *path*, each once: the overlay refuses an
 * entry whose parent it lacks. Relative to the root, without the leading "/". */
static int add_dirs(KrunFsOverlay overlay, const char *path)
{
    KrunError err;
    char *copy = strdup(path + strspn(path, "/"));
    for (char *slash = copy;; slash++) {
        bool end = *slash == '\0';
        if (*slash != '/' && !end)
            continue;
        char saved = *slash;
        *slash = '\0';
        bool seen = copy[0] == '\0';
        for (int i = 0; i < ndirs && !seen; i++)
            seen = strcmp(dirs[i], copy) == 0;
        if (!seen) {
            if (ndirs == MAX_DIRS) {
                fprintf(stderr, "pynixd-krun: more than %d directories on the root\n", MAX_DIRS);
                return 1;
            }
            dirs[ndirs++] = strdup(copy);
            CHECK(krun_fs_overlay_add_dir(overlay, KRUN_PATH(copy), 0755, &err));
        }
        *slash = saved;
        if (end)
            break;
    }
    free(copy);
    return 0;
}

static int add_file(KrunFsOverlay overlay, const char *path, const char *data, size_t len, uint32_t mode)
{
    KrunError err;
    CHECK(krun_fs_overlay_add_file(overlay, KRUN_PATH(path), ((KrunBytes){.data = (const uint8_t *)data, .len = len}),
                                   mode, false, &err));
    return 0;
}

int main(int argc, char *argv[])
{
    enum { INIT = 256, CPUS, MEMORY, DAX, RO, RW, RW_ALLOW, DISK, NEGATIVE, STATUS, EXIT, UID, GID, CWD, VSOCK_FD, VSOCK_LISTEN,
           CGROUP, USAGE, NET, SOCKET_OWNER, KERNEL, ROSETTA, TSO };
    static const struct option options[] = {
        {"init", required_argument, NULL, INIT},     {"cpus", required_argument, NULL, CPUS},
        {"memory", required_argument, NULL, MEMORY}, {"dax-window", required_argument, NULL, DAX},
        {"ro", required_argument, NULL, RO},         {"rw", required_argument, NULL, RW},
        {"status", required_argument, NULL, STATUS}, {"exit", required_argument, NULL, EXIT},
        {"cwd", required_argument, NULL, CWD},       {"rw-allow", required_argument, NULL, RW_ALLOW},
        {"disk", required_argument, NULL, DISK},     {"negative-timeout", required_argument, NULL, NEGATIVE},
        {"uid", required_argument, NULL, UID},       {"gid", required_argument, NULL, GID},
        {"vsock-fd", required_argument, NULL, VSOCK_FD}, {"vsock-listen", required_argument, NULL, VSOCK_LISTEN},
        {"cgroup", required_argument, NULL, CGROUP}, {"usage", required_argument, NULL, USAGE},
        {"net", required_argument, NULL, NET},       {"socket-owner", required_argument, NULL, SOCKET_OWNER},
        {"kernel", required_argument, NULL, KERNEL}, {"rosetta", required_argument, NULL, ROSETTA},
        {"tso", no_argument, NULL, TSO},
        {NULL, 0, NULL, 0},
    };
    const char *init = NULL, *status = NULL, *exit_path = NULL, *cwd = NULL, *cgroup = NULL, *usage_path = NULL;
    const char *kernel = NULL, *rosetta = NULL;
    bool tso = false;
    long cpus = 0, memory = 0, dax_window = 0, negative_timeout = 0, uid = (long)getuid(), gid = (long)getgid();
    long socket_uid = -1, socket_gid = -1;
    struct share shares[MAX_SHARES];
    struct disk disks[MAX_DISKS];
    struct port ports[MAX_PORTS];
    int nshares = 0, ndisks = 0, nports = 0, c;
    long net_fd = -1;
    /* What the init reads as CONFIG "net": "ADDRESS PREFIX GATEWAY MTU". */
    char net[96] = "";

    while ((c = getopt_long(argc, argv, "", options, NULL)) != -1) {
        bool ok = true;
        switch (c) {
        case INIT: init = optarg; break;
        case STATUS: status = optarg; break;
        case CWD: cwd = optarg; break;
        case EXIT: exit_path = optarg; break;
        case CGROUP: cgroup = optarg; break;
        case USAGE: usage_path = optarg; break;
        case KERNEL: kernel = optarg; break;
        case ROSETTA: ok = optarg[0] == '/'; rosetta = optarg; break;
        case TSO: tso = true; break;
        case NET: {
            char address[16], gateway[16], rest;
            unsigned prefix, mtu;
            ok = sscanf(optarg, "%ld:%15[0-9.]/%u:%15[0-9.]:%u%c", &net_fd, address, &prefix, gateway, &mtu, &rest) == 5 &&
                 net_fd >= 0 && prefix <= 32 && mtu >= 68 && mtu <= 65535;
            if (ok)
                snprintf(net, sizeof net, "%s %u %s %u\n", address, prefix, gateway, mtu);
            break;
        }
        case CPUS: ok = parse_long(optarg, 1, 255, &cpus); break;
        case MEMORY: ok = parse_long(optarg, 1, UINT32_MAX, &memory); break;
        case DAX: ok = parse_long(optarg, 0, INT64_MAX, &dax_window); break;
        case NEGATIVE: ok = parse_long(optarg, 0, INT64_MAX, &negative_timeout); break;
        case UID: ok = parse_long(optarg, 0, UINT32_MAX - 1, &uid); break;
        case GID: ok = parse_long(optarg, 0, UINT32_MAX - 1, &gid); break;
        case SOCKET_OWNER: {
            char rest;
            ok = sscanf(optarg, "%ld:%ld%c", &socket_uid, &socket_gid, &rest) == 2 && socket_uid >= 0 &&
                 socket_uid < UINT32_MAX && socket_gid >= 0 && socket_gid < UINT32_MAX;
            break;
        }
        case RO:
        case RW_ALLOW: {
            char *colon = strrchr(optarg, ':');
            ok = nshares < MAX_SHARES && colon != NULL && optarg[0] == '/';
            if (ok) {
                *colon = '\0';
                shares[nshares++] = (struct share){.dir = optarg, .allowlist = colon + 1, .writable = c == RW_ALLOW};
            }
            break;
        }
        case DISK: {
            char *colon = strrchr(optarg, ':');
            ok = ndisks < MAX_DISKS && colon != NULL && colon[1] == '/';
            if (ok) {
                *colon = '\0';
                disks[ndisks++] = (struct disk){.image = optarg, .dir = colon + 1};
            }
            break;
        }
        case VSOCK_FD: {
            char *colon = strchr(optarg, ':');
            long fd = 0;
            ok = nports < MAX_PORTS && colon != NULL;
            if (ok) {
                *colon = '\0';
                /* 0 to 3 are the command's terminal and its status. */
                ok = parse_long(optarg, 4, 63, &fd) && colon[1] != '\0';
            }
            if (ok)
                ports[nports++] = (struct port){.fd = (int)fd, .guest_path = NULL, .socket = colon + 1};
            break;
        }
        case VSOCK_LISTEN: {
            char *colon = strrchr(optarg, ':');
            ok = nports < MAX_PORTS && colon != NULL && optarg[0] == '/' && colon[1] != '\0';
            if (ok) {
                *colon = '\0';
                ports[nports++] = (struct port){.fd = -1, .guest_path = optarg, .socket = colon + 1};
            }
            break;
        }
        case RW:
            ok = nshares < MAX_SHARES && optarg[0] == '/';
            if (ok)
                shares[nshares++] = (struct share){.dir = optarg, .allowlist = NULL, .writable = true};
            break;
        default: ok = false; break;
        }
        if (!ok) {
            usage();
            return 2;
        }
    }
    if (optind >= argc || !init || !cwd || !status || !exit_path || !cpus || !memory) {
        usage();
        return 2;
    }

    long level = KRUN_LOG_LEVEL_ERROR;
    const char *level_env = getenv("PYNIXD_KRUN_LOG_LEVEL");
    if (level_env != NULL && !parse_long(level_env, KRUN_LOG_LEVEL_OFF, KRUN_LOG_LEVEL_TRACE, &level)) {
        fprintf(stderr, "pynixd-krun: PYNIXD_KRUN_LOG_LEVEL is 0 to 5, not %s\n", level_env);
        return 2;
    }

    if (usage_path != NULL) {
        pid_t parent = getpid();
        pid_t vmm = fork();
        if (vmm < 0) {
            perror("pynixd-krun: fork");
            return 1;
        }
        if (vmm > 0)
            return supervise(vmm, usage_path);
        /* pynixd kills this process at a timeout: the VMM must not outlive it. */
        if (die_with(parent))
            _exit(1);
    }
    if (cgroup != NULL && join_cgroup(cgroup))
        return 1;
#ifdef __linux__
    if (rosetta != NULL || tso) {
        fprintf(stderr, "pynixd-krun: --rosetta and --tso are macOS options\n");
        return 2;
    }
    if (filter_requests() != 0) {
        perror("pynixd-krun: seccomp");
        return 1;
    }
#endif

    /* libkrun holds a host descriptor for each inode the guest has looked up and each file a
     * DAX mapping reads: nix's closure is past a soft limit of 1024, and the guest sees EMFILE. */
    struct rlimit files;
    if (getrlimit(RLIMIT_NOFILE, &files) == 0 && files.rlim_cur < files.rlim_max) {
        files.rlim_cur = files.rlim_max;
        setrlimit(RLIMIT_NOFILE, &files);
    }

    KrunError err;
    CHECK(krun_init_log(STDERR_FILENO, (uint32_t)level, KRUN_LOG_STYLE_AUTO, 0, &err));

    size_t init_len;
    char *init_data = slurp(init, &init_len);
    if (init_data == NULL) {
        fprintf(stderr, "pynixd-krun: cannot read %s: %s\n", init, strerror(errno));
        return 1;
    }

    /* The configuration the init reads from /.pynixd. */
    char ids[64];
    snprintf(ids, sizeof ids, "%ld %ld %ld %ld\n", uid, gid, socket_uid < 0 ? uid : socket_uid,
             socket_gid < 0 ? gid : socket_gid);
    char *mounts = NULL, *args = NULL;
    size_t mounts_len = 0, args_len = 0;
    FILE *m = open_memstream(&mounts, &mounts_len);
    for (int i = 0; i < nshares; i++)
        fprintf(m, "s%d %s %s\n", i, shares[i].writable ? "rw" : "ro", shares[i].dir);
    fclose(m);
    char *disk_dirs = NULL;
    size_t disk_dirs_len = 0;
    FILE *dd = open_memstream(&disk_dirs, &disk_dirs_len);
    for (int i = 0; i < ndisks; i++)
        fprintf(dd, "%s\n", disks[i].dir);
    fclose(dd);
    char *vsock = NULL;
    size_t vsock_len = 0;
    FILE *v = open_memstream(&vsock, &vsock_len);
    for (int i = 0; i < nports; i++) {
        if (ports[i].fd >= 0)
            fprintf(v, "fd %d %d\n", FIRST_PORT + i, ports[i].fd);
        else
            fprintf(v, "listen %d %s\n", FIRST_PORT + i, ports[i].guest_path);
    }
    fclose(v);
    FILE *a = open_memstream(&args, &args_len);
    for (int i = optind; i < argc; i++)
        fwrite(argv[i], 1, strlen(argv[i]) + 1, a);
    fclose(a);

    KrunFsOverlay overlay = krun_fs_overlay_new();
    if (add_dirs(overlay, "dev") || add_dirs(overlay, "proc") || add_dirs(overlay, "sys") ||
        add_dirs(overlay, ".pynixd"))
        return 1;
    for (int i = 0; i < nshares; i++)
        if (add_dirs(overlay, shares[i].dir))
            return 1;
    if (add_file(overlay, "init", init_data, init_len, 0555) ||
        add_file(overlay, ".pynixd/mounts", mounts, mounts_len, 0444) ||
        add_file(overlay, ".pynixd/disks", disk_dirs, disk_dirs_len, 0444) ||
        add_file(overlay, ".pynixd/vsock", vsock, vsock_len, 0444) ||
        add_file(overlay, ".pynixd/argv", args, args_len, 0444) ||
        add_file(overlay, ".pynixd/status", status, strlen(status), 0444) ||
        add_file(overlay, ".pynixd/cwd", cwd, strlen(cwd), 0444) ||
        add_file(overlay, ".pynixd/exit", exit_path, strlen(exit_path), 0444) ||
        add_file(overlay, ".pynixd/ids", ids, strlen(ids), 0444))
        return 1;
    if (net_fd >= 0 && add_file(overlay, ".pynixd/net", net, strlen(net), 0444))
        return 1;
    if (rosetta != NULL && (add_dirs(overlay, ROSETTA_DIR) || add_file(overlay, ".pynixd/rosetta", "", 0, 0444)))
        return 1;

    KrunMmioDeviceManager devices = krun_mmio_device_manager_new();

    /* hvc0: the kernel's console and the build's output, on our stdout. A pipe
     * whose write end this process holds, because libkrun stops the guest when
     * a console's input reaches end of file. An inout port is no console, even
     * as port 0: the default console carries the terminal properties hvc0
     * needs. -1 skips stderr. */
    int console_in[2];
    if (pipe(console_in) != 0) {
        perror("pynixd-krun: pipe");
        return 1;
    }
    {
        KrunConsoleBuilder cb = krun_console_device_builder();
        CHECK(krun_console_builder_add_default_console(cb, console_in[0], STDOUT_FILENO, -1, &err));
        CHECK(KrunConsoleDevice console = krun_console_builder_build(cb, &err));
        krun_mmio_device_manager_add(devices, console);
    }

    {
        CHECK(KrunFsDevice root = krun_fs_device_new_null(KRUN_STR("/dev/root"), &err));
        krun_fs_device_set_overlay(root, overlay);
        krun_mmio_device_manager_add(devices, root);
    }
    for (int i = 0; i < nshares; i++) {
        char tag[16];
        snprintf(tag, sizeof tag, "s%d", i);
        if (!shares[i].writable) {
            /* Store paths never change, so the guest's cache of them never goes
             * stale: Always. Auto drops a DAX mapping in use on open, and the
             * guest takes a SIGBUS (smol-machines/smolvm#1741). */
            CHECK(KrunFsDevice fs = krun_fs_device_new_read_only(KRUN_STR(tag), KRUN_PATH(shares[i].dir), &err));
            krun_fs_device_set_dax_window_size(fs, (uint64_t)dax_window);
            CHECK(krun_fs_device_set_cache_policy(fs, KRUN_CACHE_POLICY_ALWAYS, &err));
            CHECK(krun_fs_device_set_allowlist_file(fs, KRUN_PATH(shares[i].allowlist), &err));
            CHECK(krun_fs_device_set_negative_timeout_ms(fs, (uint64_t)negative_timeout, &err));
            krun_mmio_device_manager_add(devices, fs);
        } else {
            CHECK(KrunFsDevice fs = krun_fs_device_new(KRUN_STR(tag), KRUN_PATH(shares[i].dir), &err));
            if (shares[i].allowlist) {
                CHECK(krun_fs_device_set_allowlist_file(fs, KRUN_PATH(shares[i].allowlist), &err));
            }
            krun_mmio_device_manager_add(devices, fs);
        }
    }

#ifndef __linux__
    if (rosetta != NULL) {
        CHECK(KrunFsDevice fs = krun_fs_device_new_read_only(KRUN_STR("rosetta"), KRUN_PATH(rosetta), &err));
        CHECK(krun_fs_device_set_rosetta(fs, true, &err));
        krun_mmio_device_manager_add(devices, fs);
    }
#endif

    /* In order: the guest names them vda, vdb, ... */
    for (int i = 0; i < ndisks; i++) {
        char id[16];
        snprintf(id, sizeof id, "disk%d", i);
        CHECK(KrunBlockDevice blk = krun_block_device_new(KRUN_STR(id), KRUN_PATH(disks[i].image), KRUN_DISK_FORMAT_RAW, &err));
        krun_block_device_set_sync_mode(blk, KRUN_SYNC_MODE_NONE);
        krun_mmio_device_manager_add(devices, blk);
    }

    if (net_fd >= 0) {
        /* Locally administered, as passt's own default guest MAC. */
        static const uint8_t mac[6] = {0x02, 0x00, 0x00, 0x00, 0x00, 0x01};
        CHECK(KrunNetDevice nic =
                  krun_net_device_new_unixstream_fd(KRUN_STR("eth0"), (int)net_fd, mac, NET_FEATURES, 0, &err));
        krun_mmio_device_manager_add(devices, nic);
    }

    if (nports > 0) {
        /* The guest's cid; the host is 2. */
        CHECK(KrunVsockDevice vsock_dev = krun_vsock_device_new(3, 0, &err));
        for (int i = 0; i < nports; i++)
            krun_vsock_device_add_unix_port(vsock_dev, FIRST_PORT + i, KRUN_PATH(ports[i].socket), false);
        krun_mmio_device_manager_add(devices, vsock_dev);
    }

    CHECK(KrunRngDevice rng = krun_rng_device_new(&err));
    krun_mmio_device_manager_add(devices, rng);
    /* Free page reporting: the guest's freed pages go back to the host. */
    CHECK(KrunBalloonDevice balloon = krun_balloon_device_new(&err));
    krun_mmio_device_manager_add(devices, balloon);

    KrunPayload payload;
    if (kernel != NULL) {
        /* libkrun's default command line, which a payload with its own replaces. */
        CHECK(payload = krun_payload_load_external(KRUN_PATH(kernel), KRUN_KERNEL_FORMAT_RAW, (KrunPath){0},
                                                   KRUN_STR("reboot=k panic=-1 panic_print=0 nomodule console=hvc0 "
                                                            "rootfstype=virtiofs rw quiet no-kvmapf"),
                                                   &err));
    } else {
        CHECK(payload = krun_payload_load_krunfw(&err));
    }
    krun_payload_append_cmdline(payload, KRUN_STR("root=/dev/root init=/init"));
    const char *extra = getenv("PYNIXD_KRUN_CMDLINE");
    if (extra != NULL)
        krun_payload_append_cmdline(payload, KRUN_STR(extra));

    KrunVmmBuilder builder = krun_vmm_builder_new();
    CHECK(krun_vmm_builder_vcpus(builder, (uint8_t)cpus, &err));
    CHECK(krun_vmm_builder_ram_mib(builder, (uint32_t)memory, &err));
    krun_vmm_builder_payload(builder, payload);
    krun_vmm_builder_devices(builder, devices);
#ifndef __linux__
    if (tso) {
        CHECK(krun_vmm_builder_tso(builder, true, &err));
    }
#endif

    CHECK(KrunVmm vmm = krun_vmm_builder_build(builder, &err));
    CHECK(krun_vmm_run_and_exit(vmm, &err));
    return 1;
}
