/*
 * mock_plugin_adapter.c - Mock adapter plugin for test_plugin_loader
 *
 * Built as a shared library (libmock_plugin_adapter.so) that exports
 * the wirelog_io_plugin_entry symbol.  Used by test_plugin_loader.c to
 * exercise the plugin load + register + dispatch path.
 */

#include "wirelog/io/io_adapter.h"

#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>

static int
mock_read(wirelog_io_ctx_t *ctx, int64_t **out_data, uint32_t *out_nrows,
    void *user_data)
{
    (void)ctx;
    (void)user_data;
    /* Distinguish a real adapter read from an ignored empty input. */
    fputs("mock_plugin read\n", stderr);
    *out_data = NULL;
    *out_nrows = 0;
    return 0;
}

static const wirelog_io_adapter_t mock_adapter = {
    .abi_version = WIRELOG_IO_ABI_VERSION,
    .scheme = "mock_plugin",
    .description = "mock plugin adapter for testing",
    .read = mock_read,
    .validate = NULL,
    .user_data = NULL,
};

static const wirelog_io_adapter_t *const adapter_list[] = {&mock_adapter};

WIRELOG_IO_PLUGIN_EXPORT
const wirelog_io_adapter_t *const *
wirelog_io_plugin_entry(uint32_t *n_out, uint32_t abi_ver)
{
    if (abi_ver != WIRELOG_IO_ABI_VERSION) {
        *n_out = 0;
        return NULL;
    }
    *n_out = 1;
    return adapter_list;
}
