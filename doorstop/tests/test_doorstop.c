#define WIN32_LEAN_AND_MEAN
#include <windows.h>

#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "mod_loader.h"
#include "pclntab.h"

/* Test hooks exposed by dllmain.c when compiled with -DDOORSTOP_TESTING */
bool doorstop_test_resolve_mods_dir_path(const WCHAR *module_path, WCHAR *out_dir, size_t out_cap);
bool doorstop_test_build_mods_dir(HMODULE hinst, WCHAR *out_dir, size_t out_cap);
bool doorstop_test_join_wide_path(WCHAR *out, size_t cap, const WCHAR *dir, const WCHAR *leaf);
bool doorstop_test_is_symlink_or_mount_handle(HANDLE h);
void doorstop_test_log(const WCHAR *log_path, bool log_info, bool is_error, const char *msg);

static void wr_u32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static void wr_u64(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }

static bool test_write_mem(void *dst, const uint8_t *src, size_t len) {
    memcpy(dst, src, len);
    return true;
}

static size_t fail_second_calls = 0;
static bool test_fail_second_write(void *dst, const uint8_t *src, size_t len) {
    fail_second_calls++;
    if (fail_second_calls == 2) {
        return false;
    }
    memcpy(dst, src, len);
    return true;
}

static size_t fail_commit_and_rollback_calls = 0;
static bool test_fail_commit_and_partial_rollback(void *dst, const uint8_t *src, size_t len) {
    fail_commit_and_rollback_calls++;
    /* Patch 1 commit (call 1): ok; Patch 2 commit (call 2): ok; Patch 3 commit (call 3): fail!
       Rollback Patch 2 (call 4): fail! Rollback Patch 1 (call 5): ok. */
    if (fail_commit_and_rollback_calls == 3 || fail_commit_and_rollback_calls == 4) {
        return false;
    }
    memcpy(dst, src, len);
    return true;
}

typedef struct {
    int ok_count;
    int err_count;
    int skip_count;
    char last_msg[512];
} TestLog;

static void test_log_fn(void *user, bool is_error, const char *msg) {
    TestLog *tl = (TestLog *)user;
    snprintf(tl->last_msg, sizeof(tl->last_msg), "%s", msg);
    if (is_error) tl->err_count++;
    else if (strncmp(msg, "[OK]", 4) == 0) tl->ok_count++;
    else if (strncmp(msg, "[SKIP]", 6) == 0) tl->skip_count++;
}

typedef struct {
    WCHAR log_path[MAX_PATH];
    bool log_info;
} FileLogBridge;

static void file_log_bridge_fn(void *user, bool is_error, const char *msg) {
    const FileLogBridge *bridge = (const FileLogBridge *)user;
    doorstop_test_log(bridge->log_path, bridge->log_info, is_error, msg);
}

static void build_synthetic_pclntab(
    uint8_t *buf,
    size_t buf_len,
    uint64_t header_text_start
) {
    memset(buf, 0, buf_len);
    /* Put pclntab at offset 16 (8-byte aligned) */
    uint8_t *base = buf + 16;
    wr_u32(base + 0, 0xFFFFFFF1u);
    base[4] = 0; base[5] = 0; base[6] = 1; base[7] = 8;
    wr_u64(base + 8, 2);                   /* nfunc = 2 */
    wr_u64(base + 16, 1);                  /* nfiles */
    wr_u64(base + 24, header_text_start);  /* textStart */
    wr_u64(base + 32, 72);                 /* funcnameOffset */
    wr_u64(base + 64, 256);                /* pclnOffset */

    /* funcnames at base + 72 */
    const char *fn0 = "pkg/mod.Alpha";
    const char *fn1 = "pkg/mod.Beta";
    memcpy(base + 72, fn0, strlen(fn0) + 1);
    size_t fn1_off = strlen(fn0) + 1;
    memcpy(base + 72 + fn1_off, fn1, strlen(fn1) + 1);

    /* functab at base + 256: 3 entries (2 funcs + sentinel) = 24 bytes */
    uint8_t *ft = base + 256;
    /* func 0: entryOff=0x00, funcOff=0x20 */
    wr_u32(ft + 0, 0x00);  wr_u32(ft + 4, 0x20);
    /* func 1: entryOff=0x40, funcOff=0x30 */
    wr_u32(ft + 8, 0x40);  wr_u32(ft + 12, 0x30);
    /* sentinel: entryOff=0x90 */
    wr_u32(ft + 16, 0x90); wr_u32(ft + 20, 0);

    /* funcInfo 0 at ft + 0x20 */
    wr_u32(ft + 0x20 + 0, 0x00);
    wr_u32(ft + 0x20 + 4, 0);
    /* funcInfo 1 at ft + 0x30 */
    wr_u32(ft + 0x30 + 0, 0x40);
    wr_u32(ft + 0x30 + 4, (uint32_t)fn1_off);
}

static void test_build_mods_dir(void) {
    WCHAR out[MAX_PATH];

    /* 1. Pure path resolution must map to <dir>\lgsvr-mods (never agy-mods) */
    assert(doorstop_test_resolve_mods_dir_path(L"C:\\opt\\vendor\\lgsvr\\dbghelp.dll", out, MAX_PATH));
    assert(wcscmp(out, L"C:\\opt\\vendor\\lgsvr\\lgsvr-mods") == 0);

    assert(doorstop_test_resolve_mods_dir_path(L"C:/opt/vendor/lgsvr/language_server.exe", out, MAX_PATH));
    assert(wcscmp(out, L"C:/opt/vendor/lgsvr\\lgsvr-mods") == 0);

    /* Buffer too small or missing separator rejected */
    assert(!doorstop_test_resolve_mods_dir_path(L"dbghelp.dll", out, MAX_PATH));
    assert(!doorstop_test_resolve_mods_dir_path(L"C:\\opt\\dbghelp.dll", out, 10));

    /* 2. Live build_mods_dir(NULL, ...) resolves <exe_dir>\lgsvr-mods and checks directory existence */
    WCHAR exe_path[MAX_PATH];
    DWORD n = GetModuleFileNameW(NULL, exe_path, MAX_PATH);
    assert(n > 0 && n < MAX_PATH);

    WCHAR expected_dir[MAX_PATH];
    assert(doorstop_test_resolve_mods_dir_path(exe_path, expected_dir, MAX_PATH));

    /* Clean any leftover directory first */
    WCHAR log_path[MAX_PATH];
    assert(doorstop_test_join_wide_path(log_path, MAX_PATH, expected_dir, L"doorstop.log"));
    DeleteFileW(log_path);
    RemoveDirectoryW(expected_dir);

    /* Missing directory must return false */
    assert(!doorstop_test_build_mods_dir(NULL, out, MAX_PATH));

    /* After creating <exe_dir>\lgsvr-mods, build_mods_dir must succeed with exact path */
    assert(CreateDirectoryW(expected_dir, NULL) || GetLastError() == ERROR_ALREADY_EXISTS);
    memset(out, 0, sizeof(out));
    assert(doorstop_test_build_mods_dir(NULL, out, MAX_PATH));
    assert(wcscmp(out, expected_dir) == 0);

    /* Real directory handle is not a symlink or mount point; invalid handle fails closed */
    HANDLE real_h = CreateFileW(
        expected_dir,
        FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        NULL,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        NULL
    );
    assert(real_h != INVALID_HANDLE_VALUE);
    assert(!doorstop_test_is_symlink_or_mount_handle(real_h));
    CloseHandle(real_h);
    assert(doorstop_test_is_symlink_or_mount_handle(INVALID_HANDLE_VALUE));

    /* join_wide_path fails closed on buffer overflow */
    WCHAR tiny_buf[8];
    assert(!doorstop_test_join_wide_path(tiny_buf, sizeof(tiny_buf) / sizeof(tiny_buf[0]), expected_dir, L"doorstop.log"));

    RemoveDirectoryW(expected_dir);

    /* NTFS junction on <exe_dir>\lgsvr-mods must be rejected by build_mods_dir and is_symlink_or_mount_handle */
    WCHAR target_dir[MAX_PATH];
    assert(_snwprintf(target_dir, MAX_PATH, L"%ls-junction-target", expected_dir) > 0);
    RemoveDirectoryW(target_dir);
    assert(CreateDirectoryW(target_dir, NULL) || GetLastError() == ERROR_ALREADY_EXISTS);

    WCHAR cmdline[MAX_PATH * 3];
    int clen = _snwprintf(
        cmdline,
        sizeof(cmdline) / sizeof(cmdline[0]),
        L"cmd.exe /c mklink /J \"%ls\" \"%ls\"",
        expected_dir,
        target_dir
    );
    assert(clen > 0 && (size_t)clen < sizeof(cmdline) / sizeof(cmdline[0]));

    STARTUPINFOW si;
    PROCESS_INFORMATION pi;
    memset(&si, 0, sizeof(si));
    memset(&pi, 0, sizeof(pi));
    si.cb = sizeof(si);
    assert(CreateProcessW(NULL, cmdline, NULL, NULL, FALSE, CREATE_NO_WINDOW, NULL, NULL, &si, &pi));
    assert(WaitForSingleObject(pi.hProcess, 10000) == WAIT_OBJECT_0);
    DWORD exit_code = 1;
    assert(GetExitCodeProcess(pi.hProcess, &exit_code) && exit_code == 0);
    CloseHandle(pi.hThread);
    CloseHandle(pi.hProcess);

    HANDLE junc_h = CreateFileW(
        expected_dir,
        FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        NULL,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        NULL
    );
    assert(junc_h != INVALID_HANDLE_VALUE);
    assert(doorstop_test_is_symlink_or_mount_handle(junc_h));
    CloseHandle(junc_h);

    assert(!doorstop_test_build_mods_dir(NULL, out, MAX_PATH));

    RemoveDirectoryW(expected_dir);
    RemoveDirectoryW(target_dir);
    printf("[PASS] test_build_mods_dir\n");
}

static void test_pid_prefixed_log(void) {
    WCHAR exe_path[MAX_PATH];
    DWORD n = GetModuleFileNameW(NULL, exe_path, MAX_PATH);
    assert(n > 0 && n < MAX_PATH);

    WCHAR mods_dir[MAX_PATH];
    assert(doorstop_test_resolve_mods_dir_path(exe_path, mods_dir, MAX_PATH));
    assert(CreateDirectoryW(mods_dir, NULL) || GetLastError() == ERROR_ALREADY_EXISTS);

    WCHAR log_path[MAX_PATH];
    assert(doorstop_test_join_wide_path(log_path, MAX_PATH, mods_dir, L"doorstop.log"));
    DeleteFileW(log_path);

    /* Prepare synthetic pclntab + code to exercise real mod_apply -> doorstop_log -> doorstop.log */
    uint8_t rdata[512];
    uint8_t fake_text[256];
    memset(fake_text, 0x90, sizeof(fake_text));
    uint8_t alpha_orig[] = { 0x49, 0x3b, 0x66, 0x10, 0x0f, 0x86 };
    memcpy(fake_text, alpha_orig, sizeof(alpha_orig));

    uint64_t text_va = (uint64_t)(uintptr_t)fake_text;
    build_synthetic_pclntab(rdata, sizeof(rdata), 0);
    PclntabCtx ctx;
    assert(pclntab_init_from_buffer(&ctx, rdata, sizeof(rdata), text_va, text_va + sizeof(fake_text)));

    FileLogBridge bridge;
    memset(&bridge, 0, sizeof(bridge));
    wcsncpy(bridge.log_path, log_path, MAX_PATH - 1);

    /* log_info=false: [OK] suppressed, [ERROR] still written with [pid=<pid>] prefix */
    bridge.log_info = false;
    doorstop_test_log(log_path, false, false, "[OK] suppressed-when-info-off");
    doorstop_test_log(log_path, false, true, "[ERROR] forced-error-line");

    /* log_info=true: mod_apply emits [OK] and [ERROR] through the real log writer */
    bridge.log_info = true;
    ModSpec ok_spec;
    char err[128];
    const char *j_ok =
        "{\"name\":\"no-builtin-tools\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"offset\","
        "\"offset\":0,\"expected\":\"49 3b 66 10\",\"patch\":\"31 c0 c3 90\"}";
    assert(mod_parse_json(j_ok, strlen(j_ok), &ok_spec, err, sizeof(err)));
    assert(mod_apply(&ctx, &ok_spec, test_write_mem, file_log_bridge_fn, &bridge));

    ModSpec err_spec;
    const char *j_err =
        "{\"name\":\"missing-mod\",\"symbol\":\"pkg/mod.DoesNotExist\",\"match_mode\":\"offset\","
        "\"offset\":0,\"expected\":\"90\",\"patch\":\"c3\"}";
    assert(mod_parse_json(j_err, strlen(j_err), &err_spec, err, sizeof(err)));
    assert(!mod_apply(&ctx, &err_spec, test_write_mem, file_log_bridge_fn, &bridge));

    /* Read back doorstop.log and verify strict [pid=<pid>] prefix on every single line */
    HANDLE hf = CreateFileW(log_path, GENERIC_READ, FILE_SHARE_READ, NULL, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
    assert(hf != INVALID_HANDLE_VALUE);
    char content[4096];
    DWORD bytes_read = 0;
    assert(ReadFile(hf, content, sizeof(content) - 1, &bytes_read, NULL));
    CloseHandle(hf);
    content[bytes_read] = '\0';

    char pid_prefix[64];
    int pn = snprintf(pid_prefix, sizeof(pid_prefix), "[pid=%lu] ", (unsigned long)GetCurrentProcessId());
    assert(pn > 0);
    size_t pid_prefix_len = (size_t)pn;

    int line_count = 0;
    bool saw_ok = false;
    bool saw_err_mod = false;
    bool saw_forced_err = false;
    bool saw_suppressed = false;

    char *cursor = content;
    while (*cursor != '\0') {
        char *eol = strchr(cursor, '\n');
        size_t len = eol ? (size_t)(eol - cursor) : strlen(cursor);
        if (len > 0 && cursor[len - 1] == '\r') {
            len--;
        }
        if (len > 0) {
            line_count++;
            assert(len > pid_prefix_len);
            assert(memcmp(cursor, pid_prefix, pid_prefix_len) == 0);

            char line_buf[600];
            size_t copy_len = len < sizeof(line_buf) - 1 ? len : sizeof(line_buf) - 1;
            memcpy(line_buf, cursor, copy_len);
            line_buf[copy_len] = '\0';

            const char *after_pid = line_buf + pid_prefix_len;
            if (strncmp(after_pid, "[OK] no-builtin-tools ", 22) == 0) saw_ok = true;
            if (strncmp(after_pid, "[ERROR] missing-mod: symbol not found:", 38) == 0) saw_err_mod = true;
            if (strcmp(after_pid, "[ERROR] forced-error-line") == 0) saw_forced_err = true;
            if (strstr(after_pid, "suppressed-when-info-off") != NULL) saw_suppressed = true;
        }
        if (!eol) break;
        cursor = eol + 1;
    }

    assert(line_count == 3);
    assert(saw_ok);
    assert(saw_err_mod);
    assert(saw_forced_err);
    assert(!saw_suppressed);

    DeleteFileW(log_path);
    RemoveDirectoryW(mods_dir);
    printf("[PASS] test_pid_prefixed_log (pid=%lu, verified %d lines)\n", (unsigned long)GetCurrentProcessId(), line_count);
}

static void test_pclntab(void) {
    uint8_t rdata[512];
    uint8_t fake_text[256];
    uint64_t text_va = (uint64_t)(uintptr_t)fake_text;

    /* 1. Explicit textStart */
    build_synthetic_pclntab(rdata, sizeof(rdata), text_va);
    PclntabCtx ctx;
    assert(pclntab_init_from_buffer(&ctx, rdata, sizeof(rdata), text_va, text_va + sizeof(fake_text)));

    uint64_t va = 0;
    size_t sz = 0;
    assert(pclntab_find(&ctx, "pkg/mod.Alpha", &va, &sz));
    assert(va == text_va && sz == 0x40);

    assert(pclntab_find(&ctx, "pkg/mod.Beta", &va, &sz));
    assert(va == text_va + 0x40 && sz == 0x50);

    assert(!pclntab_find(&ctx, "pkg/mod.Missing", &va, &sz));

    /* 2. Windows PE textStart == 0 fallback */
    build_synthetic_pclntab(rdata, sizeof(rdata), 0);
    assert(pclntab_init_from_buffer(&ctx, rdata, sizeof(rdata), text_va, text_va + sizeof(fake_text)));
    assert(pclntab_find(&ctx, "pkg/mod.Beta", &va, &sz));
    assert(va == text_va + 0x40 && sz == 0x50);

    /* 3. Out-of-bounds textStart rejected */
    build_synthetic_pclntab(rdata, sizeof(rdata), text_va + 0x10000);
    assert(!pclntab_init_from_buffer(&ctx, rdata, sizeof(rdata), text_va, text_va + sizeof(fake_text)));

    printf("[PASS] test_pclntab\n");
}

static void test_pattern_matcher(void) {
    uint8_t code[] = { 0x55, 0xe8, 0x11, 0x22, 0x33, 0x44, 0x48, 0x89, 0xe5, 0xc3 };
    BytePattern pat;
    memset(&pat, 0, sizeof(pat));
    assert(mod_parse_hex("e8 ?? ?? ?? ?? 48 89", true, pat.bytes, pat.mask, &pat.len));
    assert(pat.len == 7);

    size_t off = 999;
    assert(mod_find_pattern(code, sizeof(code), &pat, &off) == 1);
    assert(off == 1);

    /* 0 matches */
    assert(mod_parse_hex("90 90 90", true, pat.bytes, pat.mask, &pat.len));
    assert(mod_find_pattern(code, sizeof(code), &pat, &off) == 0);

    /* >1 ambiguous matches */
    uint8_t dup[] = { 0xe8, 0x01, 0x02, 0xe8, 0x03, 0x04 };
    assert(mod_parse_hex("e8 ?? ??", true, pat.bytes, pat.mask, &pat.len));
    assert(mod_find_pattern(dup, sizeof(dup), &pat, &off) >= 2);

    /* Wildcards rejected when allow_wildcards=false */
    uint8_t tmp[16];
    size_t tlen = 0;
    assert(!mod_parse_hex("31 ?? c3", false, tmp, NULL, &tlen));

    /* Pattern length exceeding MOD_MAX_BYTES rejected even when buf_len is larger */
    uint8_t large_buf[MOD_MAX_BYTES + 16];
    memset(large_buf, 0, sizeof(large_buf));
    memset(&pat, 0, sizeof(pat));
    pat.len = MOD_MAX_BYTES + 1;
    assert(mod_find_pattern(large_buf, sizeof(large_buf), &pat, &off) == 0);

    printf("[PASS] test_pattern_matcher\n");
}

static void test_json_and_apply(void) {
    uint8_t rdata[512];
    uint8_t fake_text[256];
    memset(fake_text, 0x90, sizeof(fake_text));
    /* Alpha at +0x00 */
    uint8_t alpha_orig[] = { 0x49, 0x3b, 0x66, 0x10, 0x0f, 0x86, 0x10, 0x00 };
    memcpy(fake_text + 0x00, alpha_orig, sizeof(alpha_orig));
    /* Beta at +0x40 */
    uint8_t beta_orig[] = { 0x55, 0xe8, 0x79, 0xfb, 0xff, 0xff, 0x48, 0x89, 0x84, 0x24, 0x90, 0x00, 0x00, 0x00 };
    memcpy(fake_text + 0x40, beta_orig, sizeof(beta_orig));

    uint64_t text_va = (uint64_t)(uintptr_t)fake_text;
    build_synthetic_pclntab(rdata, sizeof(rdata), 0);
    PclntabCtx ctx;
    assert(pclntab_init_from_buffer(&ctx, rdata, sizeof(rdata), text_va, text_va + sizeof(fake_text)));

    ModSpec spec;
    char err[128];
    TestLog log;

    /* 1. Offset mod apply */
    const char *j1 =
        "{\"name\":\"alpha\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"offset\","
        "\"offset\":0,\"expected\":\"49 3b 66 10 0f 86\",\"patch\":\"31 c0 c3\"}";
    assert(mod_parse_json(j1, strlen(j1), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.ok_count == 1 && log.err_count == 0);
    assert(fake_text[0] == 0x31 && fake_text[1] == 0xc0 && fake_text[2] == 0xc3);

    /* 2. Expected mismatch fails safely without modifying memory */
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1);

    /* 3. Pattern mod with patch_offset */
    const char *j2 =
        "{\"name\":\"beta\",\"symbol\":\"pkg/mod.Beta\",\"match_mode\":\"pattern\","
        "\"pattern\":\"e8 ?? ?? ?? ?? 48 89 84 24\",\"patch_offset\":5,\"patch\":\"31 ff c9 c3\"}";
    assert(mod_parse_json(j2, strlen(j2), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.ok_count == 1);
    assert(fake_text[0x40 + 6] == 0x31 && fake_text[0x40 + 7] == 0xff && fake_text[0x40 + 9] == 0xc3);

    /* 4. Disabled mod skipped */
    const char *j3 =
        "{\"name\":\"off\",\"enabled\":false,\"symbol\":\"pkg/mod.Missing\","
        "\"expected\":\"90\",\"patch\":\"c3\"}";
    assert(mod_parse_json(j3, strlen(j3), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.skip_count == 1 && log.err_count == 0);

    /* 5. Multi-patch array */
    const char *j4 =
        "{\"name\":\"multi\",\"patches\":["
        "{\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"expected\":\"31 c0 c3\",\"patch\":\"90 90 90\"},"
        "{\"symbol\":\"pkg/mod.Beta\",\"offset\":0,\"expected\":\"55\",\"patch\":\"c3\"}"
        "]}";
    assert(mod_parse_json(j4, strlen(j4), &spec, err, sizeof(err)));
    assert(spec.patch_count == 2);
    memset(&log, 0, sizeof(log));
    assert(mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(fake_text[0] == 0x90 && fake_text[0x40] == 0xc3);

    /* 5b. All-or-nothing atomicity: missing symbol in patch #2 leaves patch #1 untouched */
    const char *j_atomic_missing =
        "{\"name\":\"atomic-missing\",\"patches\":["
        "{\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"expected\":\"90 90 90\",\"patch\":\"cc cc cc\"},"
        "{\"symbol\":\"pkg/mod.MissingSymbol\",\"offset\":0,\"expected\":\"55\",\"patch\":\"c3\"}"
        "]}";
    assert(mod_parse_json(j_atomic_missing, strlen(j_atomic_missing), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1);
    assert(fake_text[0] == 0x90 && fake_text[1] == 0x90 && fake_text[2] == 0x90);

    /* 6. Malformed JSON, duplicate patches, & oversized rejected */
    assert(!mod_parse_json("{bad", 4, &spec, err, sizeof(err)));
    assert(!mod_parse_json(j1, MOD_MAX_FILE_BYTES + 1, &spec, err, sizeof(err)));
    const char *j_dup =
        "{\"name\":\"dup\",\"patches\":[{\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"expected\":\"90\",\"patch\":\"90\"}],"
        "\"patches\":[{\"symbol\":\"pkg/mod.Beta\",\"offset\":0,\"expected\":\"c3\",\"patch\":\"c3\"}]}";
    assert(!mod_parse_json(j_dup, strlen(j_dup), &spec, err, sizeof(err)));

    /* 7. Pattern offset signed overflow rejected */
    const char *j_ovf =
        "{\"name\":\"ovf\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"pattern\","
        "\"pattern\":\"90 90 90\",\"patch_offset\":9223372036854775807,\"patch\":\"c3\"}";
    assert(mod_parse_json(j_ovf, strlen(j_ovf), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1);

    /* 8. Partial multi-patch write failure rolls back prior patches */
    fail_second_calls = 0;
    fake_text[0] = 0xAA;
    fake_text[0x40] = 0xBB;
    const char *j_rb =
        "{\"name\":\"rb\",\"patches\":["
        "{\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"expected\":\"aa\",\"patch\":\"11\"},"
        "{\"symbol\":\"pkg/mod.Beta\",\"offset\":0,\"expected\":\"bb\",\"patch\":\"22\"}"
        "]}";
    assert(mod_parse_json(j_rb, strlen(j_rb), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &spec, test_fail_second_write, test_log_fn, &log));
    assert(log.err_count == 1);
    assert(strstr(log.last_msg, "rolled back 1 patch") != NULL);
    assert(fake_text[0] == 0xAA && fake_text[0x40] == 0xBB);

    /* 8b. Rollback write failure reports both rolled_back and rollback_failed in [ERROR] */
    fail_commit_and_rollback_calls = 0;
    fake_text[0] = 0xAA;
    fake_text[1] = 0xCC;
    fake_text[0x40] = 0xBB;
    const char *j_rb_fail =
        "{\"name\":\"rb-fail\",\"patches\":["
        "{\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"expected\":\"aa\",\"patch\":\"11\"},"
        "{\"symbol\":\"pkg/mod.Alpha\",\"offset\":1,\"expected\":\"cc\",\"patch\":\"33\"},"
        "{\"symbol\":\"pkg/mod.Beta\",\"offset\":0,\"expected\":\"bb\",\"patch\":\"22\"}"
        "]}";
    assert(mod_parse_json(j_rb_fail, strlen(j_rb_fail), &spec, err, sizeof(err)));
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &spec, test_fail_commit_and_partial_rollback, test_log_fn, &log));
    assert(log.err_count == 1);
    assert(strncmp(log.last_msg, "[ERROR] rb-fail:", 16) == 0);
    assert(strstr(log.last_msg, "rolled_back=1") != NULL);
    assert(strstr(log.last_msg, "rollback_failed=1") != NULL);
    /* Patch 1 rolled back to 0xAA, Patch 2 rollback failed so 0x33 remained, Patch 3 never applied */
    assert(fake_text[0] == 0xAA && fake_text[1] == 0x33 && fake_text[0x40] == 0xBB);

    /* 8c. Decoded control characters (< 0x20) in "name" and "symbol" rejected */
    const char *j_ctrl_cases[] = {
        "{\"name\":\"bad\\nname\",\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"patch\":\"90\"}",
        "{\"name\":\"bad\\rname\",\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"patch\":\"90\"}",
        "{\"name\":\"bad\\tname\",\"symbol\":\"pkg/mod.Alpha\",\"offset\":0,\"patch\":\"90\"}",
        "{\"name\":\"ok-name\",\"symbol\":\"pkg/mod.Alpha\\n\",\"offset\":0,\"patch\":\"90\"}",
        "{\"name\":\"ok-name\",\"symbol\":\"pkg/mod.Alpha\\r\",\"offset\":0,\"patch\":\"90\"}",
        "{\"name\":\"ok-name\",\"symbol\":\"pkg/mod.Alpha\\t\",\"offset\":0,\"patch\":\"90\"}",
    };
    for (size_t ci = 0; ci < sizeof(j_ctrl_cases) / sizeof(j_ctrl_cases[0]); ++ci) {
        err[0] = '\0';
        assert(!mod_parse_json(j_ctrl_cases[ci], strlen(j_ctrl_cases[ci]), &spec, err, sizeof(err)));
        assert(strcmp(err, "control character in string") == 0);
    }

    /* 9. Cross-mode offset/patch_offset/pattern conflicts rejected */
    const char *j_both_offsets =
        "{\"name\":\"bad1\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"offset\","
        "\"offset\":0,\"patch_offset\":0,\"expected\":\"aa\",\"patch\":\"11\"}";
    assert(!mod_parse_json(j_both_offsets, strlen(j_both_offsets), &spec, err, sizeof(err)));
    assert(strcmp(err, "cannot specify both offset and patch_offset") == 0);

    const char *j_off_with_pat =
        "{\"name\":\"bad2\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"offset\","
        "\"offset\":0,\"pattern\":\"aa\",\"expected\":\"aa\",\"patch\":\"11\"}";
    assert(!mod_parse_json(j_off_with_pat, strlen(j_off_with_pat), &spec, err, sizeof(err)));
    assert(strcmp(err, "offset mode cannot specify pattern or patch_offset") == 0);

    const char *j_off_with_poff =
        "{\"name\":\"bad3\",\"symbol\":\"pkg/mod.Alpha\","
        "\"patch_offset\":0,\"expected\":\"aa\",\"patch\":\"11\"}";
    assert(!mod_parse_json(j_off_with_poff, strlen(j_off_with_poff), &spec, err, sizeof(err)));
    assert(strcmp(err, "offset mode cannot specify pattern or patch_offset") == 0);

    const char *j_pat_with_off =
        "{\"name\":\"bad4\",\"symbol\":\"pkg/mod.Alpha\",\"match_mode\":\"pattern\","
        "\"pattern\":\"aa\",\"offset\":0,\"patch\":\"11\"}";
    assert(!mod_parse_json(j_pat_with_off, strlen(j_pat_with_off), &spec, err, sizeof(err)));
    assert(strcmp(err, "pattern mode cannot specify offset") == 0);

    /* 10. Direct ModSpec bounds checks reject invalid patch_count and patch_len */
    uint8_t saved_text[sizeof(fake_text)];
    memcpy(saved_text, fake_text, sizeof(fake_text));

    ModSpec bad_spec;
    memset(&bad_spec, 0, sizeof(bad_spec));
    snprintf(bad_spec.name, sizeof(bad_spec.name), "bounds");
    bad_spec.enabled = true;
    snprintf(bad_spec.patches[0].symbol, sizeof(bad_spec.patches[0].symbol), "pkg/mod.Alpha");
    bad_spec.patches[0].match_mode = MATCH_MODE_OFFSET;
    bad_spec.patches[0].offset = 0;
    bad_spec.patches[0].patch[0] = 0x55;
    bad_spec.patches[0].patch_len = 1;

    bad_spec.patch_count = 0;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid patch count") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patch_count = MOD_MAX_PATCHES + 1;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid patch count") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patch_count = 1;
    bad_spec.patches[0].patch_len = 0;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid patch length") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patch_count = 1;
    bad_spec.patches[0].patch_len = MOD_MAX_BYTES + 1;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid patch length") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patches[0].patch_len = 1;
    bad_spec.patches[0].expected.len = MOD_MAX_BYTES + 1;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid expected length") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patches[0].expected.len = 0;
    bad_spec.patches[0].match_mode = MATCH_MODE_PATTERN;
    bad_spec.patches[0].pattern.len = 0;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid pattern length") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patches[0].pattern.len = MOD_MAX_BYTES + 1;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid pattern length") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    bad_spec.patches[0].pattern.len = 1;
    bad_spec.patches[0].match_mode = (ModMatchMode)99;
    memset(&log, 0, sizeof(log));
    assert(!mod_apply(&ctx, &bad_spec, test_write_mem, test_log_fn, &log));
    assert(log.err_count == 1 && strstr(log.last_msg, "invalid match_mode") != NULL);
    assert(memcmp(fake_text, saved_text, sizeof(fake_text)) == 0);

    printf("[PASS] test_json_and_apply\n");
}

static void test_parse_curated_mods_dir(const char *dir_utf8) {
    WCHAR dir_w[MAX_PATH];
    int dn = MultiByteToWideChar(CP_UTF8, 0, dir_utf8, -1, dir_w, MAX_PATH);
    assert(dn > 0 && dn < MAX_PATH);

    WCHAR pat[MAX_PATH];
    assert(doorstop_test_join_wide_path(pat, MAX_PATH, dir_w, L"*.json"));

    WIN32_FIND_DATAW fd;
    HANDLE hfind = FindFirstFileW(pat, &fd);
    assert(hfind != INVALID_HANDLE_VALUE);

    char *buf = (char *)HeapAlloc(GetProcessHeap(), 0, MOD_MAX_FILE_BYTES + 1);
    ModSpec *spec = (ModSpec *)HeapAlloc(GetProcessHeap(), 0, sizeof(ModSpec));
    assert(buf && spec);

    int count = 0;
    bool saw_allow_midturn_fork = false;
    bool saw_context_1m = false;
    bool saw_no_fork_notice = false;
    bool saw_no_sonar_monitoring = false;
    bool saw_no_tool_output_truncation = false;
    bool saw_parallel_mcp_tools = false;
    do {
        if ((fd.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0) {
            continue;
        }
        WCHAR full_path[MAX_PATH];
        assert(doorstop_test_join_wide_path(full_path, MAX_PATH, dir_w, fd.cFileName));

        HANDLE hf = CreateFileW(full_path, GENERIC_READ, FILE_SHARE_READ, NULL, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
        assert(hf != INVALID_HANDLE_VALUE);
        LARGE_INTEGER fsize;
        assert(GetFileSizeEx(hf, &fsize) && fsize.QuadPart > 0 && fsize.QuadPart <= (LONGLONG)MOD_MAX_FILE_BYTES);
        DWORD bytes_read = 0;
        assert(ReadFile(hf, buf, (DWORD)fsize.QuadPart, &bytes_read, NULL) && bytes_read == (DWORD)fsize.QuadPart);
        CloseHandle(hf);
        buf[bytes_read] = '\0';

        char err[192];
        if (!mod_parse_json(buf, (size_t)bytes_read, spec, err, sizeof(err))) {
            fprintf(stderr, "[FAIL] mod_parse_json failed: %s\n", err);
            assert(false);
        }
        assert(spec->enabled);
        assert(spec->patch_count > 0 && spec->patch_count <= MOD_MAX_PATCHES);
        if (strcmp(spec->name, "allow-midturn-fork") == 0) {
            assert(spec->patch_count == 1);
            saw_allow_midturn_fork = true;
        } else if (strcmp(spec->name, "context-1m") == 0) {
            assert(spec->patch_count == 6);
            saw_context_1m = true;
        } else if (strcmp(spec->name, "no-fork-notice") == 0) {
            assert(spec->patch_count == 1);
            saw_no_fork_notice = true;
        } else if (strcmp(spec->name, "no-sonar-monitoring") == 0) {
            assert(spec->patch_count == 3);
            saw_no_sonar_monitoring = true;
        } else if (strcmp(spec->name, "no-tool-output-truncation") == 0) {
            assert(spec->patch_count == 5);
            saw_no_tool_output_truncation = true;
        } else if (strcmp(spec->name, "parallel-mcp-tools") == 0) {
            assert(spec->patch_count == 2);
            saw_parallel_mcp_tools = true;
        }
        count++;
    } while (FindNextFileW(hfind, &fd));

    FindClose(hfind);
    HeapFree(GetProcessHeap(), 0, spec);
    HeapFree(GetProcessHeap(), 0, buf);

    assert(saw_allow_midturn_fork);
    assert(saw_context_1m);
    assert(saw_no_fork_notice);
    assert(saw_no_sonar_monitoring);
    assert(saw_no_tool_output_truncation);
    assert(saw_parallel_mcp_tools);
    assert(count == 22);
    printf("[PASS] test_parse_curated_mods_dir (%d mods parsed by C11 mod_parse_json)\n", count);
}

int main(int argc, char **argv) {
    test_build_mods_dir();
    test_pid_prefixed_log();
    test_pclntab();
    test_pattern_matcher();
    test_json_and_apply();
    if (argc > 1 && argv[1][0] != '\0') {
        test_parse_curated_mods_dir(argv[1]);
    }
    printf("All doorstop C unit tests passed.\n");
    return 0;
}
