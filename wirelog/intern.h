/*
 * intern.h - Symbol Intern Table
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * INTERNAL HEADER - not installed, not part of public API.
 * Bidirectional mapping between strings and integer IDs for symbol
 * interning.  Strings are interned at parse/load time; integer IDs
 * are used throughout the DD execution pipeline.
 *
 * Thread safety (Issue #958): one table is shared by every parallel
 * evaluation worker, so all four accessors below are safe to call
 * concurrently on the same table.  wl_intern_put() and wl_intern_get()
 * serialize with each other; wl_intern_reverse() and wl_intern_count()
 * are lock-free and may run concurrently with a put().  Note that this
 * makes the id a string receives dependent on worker interleaving:
 * ids are unique and stable for the lifetime of the table, but not
 * reproducible across runs when workers intern in parallel.
 * That is user-visible, not merely internal: ordering comparisons and
 * digests over symbols resolve through the id rather than the string
 * bytes, so a query using them over symbols created during evaluation
 * can give a different answer on a different run at W > 1.  Those are
 * pre-existing defects tracked separately; they are reachable now
 * because the same programs used to crash instead.
 * Creation and unpinned owner destruction must not overlap other calls.
 * Owner retirement may overlap reads protected by independently held pins.
 */

#ifndef WIRELOG_INTERN_H
#define WIRELOG_INTERN_H

#include <stdint.h>
#include "evaluation_control.h"

typedef struct wl_intern wl_intern_t;
typedef struct wl_columnar_memory_governor_ref
    wl_columnar_memory_governor_ref_t;

/* Internal status preserving governor admission denial at facade boundaries. */
#ifndef WL_ERR_MEMORY_BUDGET
#define WL_ERR_MEMORY_BUDGET 0x10001
#endif
#define WL_INTERN_ERR_MEMORY_BUDGET WL_ERR_MEMORY_BUDGET

/* Attach program-owned intern storage to a retained governor.  Existing
 * bytes are admitted transactionally.  EBUSY means a live session, worker
 * or result still holds the owning governor and the caller must continue
 * using that owner; once the table is the only holder of that governor,
 * the next attach rebinds it (Issue #1469): the retained footprint is
 * admitted under the new governor first and only then credited back to
 * the orphaned one, so a refused rebind leaves both unchanged.  A budget
 * denial is WL_INTERN_ERR_MEMORY_BUDGET and a total the governor cannot
 * represent is EOVERFLOW.  EINVAL reports an attached table with no
 * retained bytes, which the #1431 invariant rules out.  EALREADY means
 * @governor already owns the table. */
int
wl_intern_attach_memory_governor(
    wl_intern_t *intern,
    wl_columnar_memory_governor_ref_t *governor);

int
wl_intern_detach_memory_governor(
    wl_intern_t *intern,
    wl_columnar_memory_governor_ref_t *governor);

/**
 * wl_intern_create:
 *
 * Create a new empty intern table.
 *
 * Returns: new intern table, or NULL on allocation failure.
 */
wl_intern_t *
wl_intern_create(void);

/**
 * wl_intern_free:
 * @intern: (transfer full): Intern table to free (NULL-safe).
 *
 * Relinquish the original owner and close new pin admission. Free the table
 * and strings immediately without pins, otherwise when the last pin releases.
 * This consumes the owner exactly once; ordinary unpinned borrowers must stop.
 */
void
wl_intern_free(wl_intern_t *intern);

/* A pin keeps the table and immutable string addresses alive after the original
 * owner calls free. Acquire only from a live owner, without racing its free;
 * the table must already be attached to the matching governor. Returns EINVAL
 * for missing/mismatched admission, EPIPE after owner retirement, EOVERFLOW on
 * saturation. Pin state is mutex-protected. Each successful acquire needs one
 * release; no release may overlap reads using that pin. Free closes new pins,
 * and the last pin then destroys the table. Detach/rebind are BUSY while pinned.
 * Existing put/get/reverse users still need their owner or pin to remain live. */
int wl_intern_pin_acquire(wl_intern_t *intern,
    wl_columnar_memory_governor_ref_t *governor);
void wl_intern_pin_release(wl_intern_t *intern);

/**
 * wl_intern_put:
 * @intern: Intern table.
 * @str:    String to intern (must not be NULL).
 *
 * Intern a string.  If the string was previously interned, returns
 * the existing ID.  Otherwise assigns a new sequential ID.
 *
 * Returns: non-negative ID on success, -1 if @str is NULL.
 */
int64_t
wl_intern_put(wl_intern_t *intern, const char *str);

/* Status-preserving variant for callers that must distinguish governor
 * denial, ordinary allocation failure, and arithmetic overflow. */
int
wl_intern_put_checked(wl_intern_t *intern, const char *str, int64_t *out_id);

/**
 * wl_intern_get:
 * @intern: Intern table.
 * @str:    String to look up (must not be NULL).
 *
 * Look up a string without inserting it.
 *
 * Returns: non-negative ID if found, -1 if not found or @str is NULL.
 */
/* #2299 controlled transaction; raw put behavior remains unchanged.
 * Requires live owner or matching pin, immutable terminated source through
 * preparation, exclusive out and stable governor attachment. Ungoverned
 * tables use an explicit final guarded cutoff. Nonzero leaves out unchanged.
 * Before commit, count/slots/reverse pointers/governor footprint are unchanged.
 * After cutoff publication is indivisible, mandatory free/refund never polls.
 * Temporary string copy is prepared outside writer lock, then used exclusively.
 * Memory denial preserves WL_INTERN_ERR_MEMORY_BUDGET; other errno/control
 * stops remain distinct. No byte-dependent raw hash/copy/compare/resize loops.
 * Tests must not call a locking table API from a locked checkpoint (3..17).
 * Phase2 is the unlocked prepared-copy boundary for concurrent duplicates. */
int wl_intern_control_put_attempt(wl_intern_t *, const char *, int64_t *,
    wl_evaluation_control_t *, uint64_t);
#ifdef WL_SESSION_TEST_HOOKS
extern void (*wl_intern_control_test_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t);
extern int wl_intern_control_test_fail_allocation;
uint32_t wl_intern_control_test_slot_capacity(const wl_intern_t *);
#endif

int64_t
wl_intern_get(const wl_intern_t *intern, const char *str);

/**
 * wl_intern_reverse:
 * @intern: Intern table.
 * @id:     ID to look up.
 *
 * Reverse-map an ID back to the original string.
 *
 * Returns: interned string (owned by table, do not free), or NULL
 *          if @id is out of range.
 */
const char *
wl_intern_reverse(const wl_intern_t *intern, int64_t id);

/**
 * wl_intern_count:
 * @intern: Intern table.
 *
 * Returns: number of interned strings.
 */
uint32_t
wl_intern_count(const wl_intern_t *intern);

#endif /* WIRELOG_INTERN_H */
