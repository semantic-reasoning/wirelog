/*
 * test_cli_watch.c - CLI watch-mode tests
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 */

#include "../wirelog/cli/driver.h"

#include "test_tmpdir.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* A float column and a float inline slot read decimal text, as a CSV file
 * does.  A line whose float does not parse is not inserted. */
static int
test_watch_float_input(void)
{
    static const char src[] =
        ".decl n(a: int64, b: float, c: pair(symbol, float) inline)\n"
        ".decl o(a: int64, b: float, c: pair(symbol, float) inline)\n"
        "o(A, B, S, F) :- n(A, B, S, F).\n";
    static const char want[] = "+o(1, 2.5, \"x\", 4)\n";
    char inpath[512];
    char outpath[512];
    test_tmppath(inpath, sizeof(inpath), "wirelog_test_watch_float.in");
    test_tmppath(outpath, sizeof(outpath), "wirelog_test_watch_float.out");

    FILE *in = fopen(inpath, "w");
    if (!in)
        return 1;
    fputs("n 1 2.5 x 4\nn 2 2.5z x 4\nn 3 abc x 4\nn 4 inf x 4\n", in);
    fclose(in);
    FILE *out = freopen(inpath, "r", stdin) ? fopen(outpath, "w") : NULL;
    if (!out) {
        remove(inpath);
        return 1;
    }
    int rc = wl_run_pipeline(src, 1, false, true, 0, out);
    fclose(out);

    char *output = wl_read_file(outpath);
    size_t len = output ? strcspn(output, "\r\n") : 0;
    int ok = rc == 0 && output && len == strlen(want) - 1
        && strncmp(output, want, len) == 0
        && strstr(output + len, "o(") == NULL;
    if (!ok)
        fprintf(stderr, "float watch input: rc=%d output '%s'\n", rc,
            output ? output : "(none)");
    free(output);
    remove(inpath);
    remove(outpath);
    return ok ? 0 : 1;
}

int
main(void)
{
    if (test_watch_float_input() != 0)
        return 1;

    char inpath[512];
    test_tmppath(inpath, sizeof(inpath), "wirelog_test_watch_string.in");
    FILE *in = fopen(inpath, "w");
    if (!in) {
        fprintf(stderr, "cannot create watch input file\n");
        return 1;
    }
    const size_t value_len = 5000;
    char *value = (char *)malloc(value_len + 1);
    if (!value) {
        fclose(in);
        remove(inpath);
        fprintf(stderr, "cannot allocate watch value\n");
        return 1;
    }
    memset(value, 'A', value_len);
    value[value_len] = '\0';
    fprintf(in, "person \"%s\"\n", value);
    fclose(in);

    if (!freopen(inpath, "r", stdin)) {
        free(value);
        remove(inpath);
        fprintf(stderr, "cannot redirect stdin\n");
        return 1;
    }

    char outpath[512];
    test_tmppath(outpath, sizeof(outpath), "wirelog_test_watch_string.out");
    FILE *out = fopen(outpath, "w");
    if (!out) {
        free(value);
        remove(inpath);
        fprintf(stderr, "cannot create output file\n");
        return 1;
    }

    const char *src = ".decl person(name: string)\n"
        ".decl seen(name: string)\n"
        "seen(name) :- person(name).\n";

    int rc = wl_run_pipeline(src, 1, false, true, 0, out);
    fclose(out);
    if (rc != 0) {
        free(value);
        remove(inpath);
        remove(outpath);
        fprintf(stderr, "wl_run_pipeline returned %d\n", rc);
        return 1;
    }

    char *output = wl_read_file(outpath);
    if (!output) {
        free(value);
        remove(inpath);
        remove(outpath);
        fprintf(stderr, "cannot read output file\n");
        return 1;
    }

    int ok = strstr(output, value) != NULL;
    char *first = strstr(output, "seen(");
    if (first && strstr(first + 5, "seen(") != NULL)
        ok = 0;
    if (!ok)
        fprintf(stderr, "expected one complete wide watch tuple\n");

    free(output);
    free(value);
    remove(inpath);
    remove(outpath);
    return ok ? 0 : 1;
}
