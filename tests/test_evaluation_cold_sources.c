/* #2301: cold (spill-backed) sources in controlled single-worker sessions.
 *
 * A controlled session (an evaluation control, an enforcing governor, one
 * worker) and an uncontrolled one are created with the same program, spill
 * store and JOIN caps, get the same rows, and seal the same input or load it
 * through begin/append/finish. The controlled STEP reads the cold binding
 * through the composed cold scan attempt; the test checks for every admitted
 * case that the attempt's checkpoint fired, that neither the unmetered raw
 * cold scan, the raw cold aggregate, the raw cold-left JOIN, the raw cold JOIN
 * aggregate nor the raw JOIN of a cold right input ran, and that both sessions
 * hold the same head image, row values and column types, after a first and a
 * second STEP, and that a controlled SNAPSHOT after each STEP delivers every
 * head row and what the uncontrolled SNAPSHOT delivers, passing no checkpoint,
 * moving no raw cold counter and returning every reservation. A fresh pair of
 * sessions with the same inputs then takes a controlled SNAPSHOT before any
 * STEP: it passes the cold scans, moves no raw cold counter and delivers what
 * the uncontrolled SNAPSHOT delivers, and the STEP after it completes without
 * a checkpoint. The cold right input cases run as their own test,
 * evaluation_cold_right_sources, which passes this executable the argument
 * "right".
 *
 * Five shapes are admitted, each case asserting its plan's op order and
 * whether the cold input is the left input or the JOIN's right one. VARIABLE
 * over the cold input, a direct MAP/FILTER prefix with at least one MAP, then
 * the rule's final CONSOLIDATE: the corpus has one and two FILTERs before the
 * MAP, an empty input, an input every row of which is filtered out, 70-column
 * rows, with one and with two FILTERs, STRING lanes from program facts, and a
 * second stratum that reads the head. The planner puts every FILTER before the
 * MAP, so a FILTER after a permuting MAP comes from a plan the test edits; its
 * image is also compared with an uncontrolled session that keeps the input
 * resident. VARIABLE, a direct MAP/FILTER prefix, possibly empty, then a
 * REDUCE that the uncontrolled cold aggregate admits and the final
 * CONSOLIDATE; the scan's output then feeds the controlled REDUCE, whose
 * checkpoint the test also requires. The corpus has a grouped COUNT and MIN, a
 * MAX in the head's first column, a scalar COUNT over 6, 20 and 200 rows, a
 * scalar SUM over an empty input, a scalar COUNT over an input every row of
 * which is filtered out, a FILTER before a grouped SUM over 6 and 20 rows and
 * before a grouped COUNT, a STRING group key from program facts, and, from an
 * edited plan, a permuting MAP before a grouped SUM, compared also with the
 * resident input. And VARIABLE, a direct MAP/FILTER prefix, possibly empty,
 * then a JOIN with a resident right input and the operators after it that the
 * uncontrolled cold JOIN admits; the scan's output feeds the controlled JOIN,
 * whose checkpoint the test requires, and the uncontrolled session is checked
 * to have read the input through the raw cold-left JOIN or the raw scan. The
 * corpus has a JOIN right after the VARIABLE over 6, 20 and 200 rows and with
 * an empty right input, an equality FILTER before the JOIN over 6 and 20 rows
 * and with every row filtered out, a STRING key from program facts, and, from
 * an edited plan, a permuting MAP before the JOIN, compared also with the
 * resident input. Each JOIN case with right rows, other than the filtered-out
 * one, publishes rows. And the JOIN shape followed by a COUNT, MIN or MAX that
 * the uncontrolled cold JOIN aggregate admits, as the rule's next to last op:
 * the controlled REDUCE then runs over the controlled JOIN's output, both
 * checkpoints are required, and the uncontrolled session is checked to have
 * run the raw cold JOIN aggregate. The corpus has a grouped COUNT right after
 * the VARIABLE over 6 and 20 rows and over a four-column input, a grouped
 * COUNT whose right input holds three rows per key, checked to count every
 * pair of the JOIN, a MIN after an equality FILTER before the JOIN, a MAX
 * after a FILTER that follows the JOIN, a STRING JOIN key and group key from
 * program facts, and, with a right input declared but never inserted, a scalar
 * COUNT, that MIN, that MAX and a COUNT grouped by a STRING column of the
 * right input, each of which publishes no row. These cases are compared also
 * with an uncontrolled and a controlled session that keep the input resident.
 * And a cold input read as the right input of a JOIN at the rule's second op,
 * after a VARIABLE over a resident input, with no REDUCE: the cold scan copies
 * the input whole, the controlled JOIN reads the copy, the scan's and the
 * JOIN's checkpoints are required, the scan's with its right-input flag, and
 * the uncontrolled session is checked to have run the raw JOIN of a cold right
 * input. The corpus has the JOIN over 6, 20 and 200 cold rows, with the head
 * keeping every column and with a projection, over a four-column cold input,
 * with a left input declared but never inserted, and with a STRING key from
 * program facts. These cases other than the one from facts are compared also
 * with an uncontrolled and a controlled session that keep both inputs
 * resident. The JOIN that reads a cold right input may instead be the rule's
 * first JOIN after an equality FILTER over the resident input, which then
 * joins the FILTER's output with the copy. The corpus has it over 6 and 20
 * cold rows and over 10 cold rows of four columns, followed by a second,
 * one-key JOIN of the resident input, followed by a grouped COUNT and with two
 * keys, the resident rows from program facts, and, from an edited plan, after
 * a permuting MAP over the resident input, which the copy's columns do not
 * follow; each of these cases is compared also with an uncontrolled and a
 * controlled session that keep both inputs resident. The JOIN that reads a
 * cold right input may also come after one or more JOINs of the resident input
 * with itself, with no REDUCE; the copy is then scanned when the rule reaches
 * that JOIN, which the test checks from the JOIN checkpoints that come before
 * the scan's first. The corpus has it after one such JOIN over 6 and 20 cold
 * rows, with the key from the earlier JOIN's left or right input, after an
 * equality FILTER before the earlier JOIN, after two such JOINs, followed by a
 * further JOIN of the resident input, with two keys over 6 and 20 cold rows,
 * with two keys followed by a FILTER, and with a STRING key from program
 * facts; each of these cases with generated rows is compared also with an
 * uncontrolled and a controlled session that keep both inputs resident. The
 * JOIN that reads the cold input, as its left or its right input, may have two
 * keys, and so may a JOIN after it; in the generated cases the rows of the
 * resident input match the cold rows on both keys or on the first only. Where
 * only the JOIN that reads the cold input has two keys, the first column of
 * every head row is checked to be that of a row that matches on both. The
 * corpus has, with the cold input on the left, the JOIN right after the
 * VARIABLE over 6 and 20 rows, with an empty right input, followed by a FILTER
 * and followed by a second, one-key JOIN of the right input, the JOIN after an
 * equality FILTER, a grouped COUNT after the JOIN over 6 and 20 rows, a MAX
 * after the equality FILTER and, from program facts, a JOIN and a COUNT whose
 * INT64 and STRING keys sit at other positions in the two inputs; and with the
 * cold input on the right, the JOIN over 6 and 20 cold rows, followed by a
 * FILTER, with a left input declared but never inserted, followed by a second,
 * one-key JOIN of the left input, a grouped COUNT, a MAX and, from program
 * facts, a JOIN with keys at other positions. Where a later JOIN has two keys,
 * each head row is checked to hold two equal values or, in the cases with a
 * one-key JOIN of a cold right input, an even row index of the resident input,
 * which a later JOIN on its first or its second key alone does not give in the
 * generated cases with 20 rows in both inputs. The corpus has, with the cold
 * input on the left, a one-key JOIN followed by a two-key JOIN of the right
 * input over 6 and 20 cold rows, with an empty right input and after an
 * equality FILTER, a two-key JOIN followed by another, and, from program
 * facts, two two-key JOINs whose INT64 and STRING keys sit at other positions
 * in the two inputs and a one-key JOIN followed by a two-key JOIN whose first
 * key is the cold input's second column; and with the cold input on the right,
 * a one-key JOIN followed by a two-key JOIN of the left input over 6 and 20
 * cold rows and with a left input declared but never inserted, a two-key JOIN
 * followed by another and, from program facts, a two-key JOIN followed by
 * another whose second key comes from the cold input's last column. Each of
 * these cases asserts that its last JOIN comes after the one that reads the
 * cold input and has two keys. Each of these cases other than those from
 * program facts without an aggregate is compared also with an uncontrolled and
 * a controlled session that keep the inputs resident.
 *
 * Stops: for every cold scan checkpoint k of a calibrated run, a cancellation
 * and a work-limit stop at k on a first STEP: for the projection on the seal
 * and on the loading route and for 70-column rows, and for a filtered grouped
 * SUM on the seal route. For every checkpoint of the controlled REDUCE that
 * follows the scan, the same stops for a filtered grouped SUM over six rows on
 * the seal route and a scalar COUNT over six rows on the loading route. For
 * every checkpoint of the scan, the same stops for the filtered JOIN over six
 * rows on the seal route; for every checkpoint of the controlled JOIN that
 * follows it, a work-limit stop for that JOIN on the seal route and a
 * cancellation for the JOIN right after the VARIABLE over six rows on the
 * loading route. For every checkpoint of the controlled REDUCE after a JOIN, a
 * cancellation for the grouped COUNT right after the VARIABLE over six rows on
 * the seal route. For every checkpoint of the scan of a cold right input over
 * six rows, both stops on both routes; for every checkpoint of the JOIN that
 * reads its copy, a work-limit stop on the seal route and a cancellation on
 * the loading route; the same after an equality FILTER over the resident
 * input, and a cancellation at every checkpoint of the REDUCE of a grouped
 * COUNT after such a JOIN over 20 cold rows on the seal route; and the same
 * after a JOIN of the resident input with itself, the JOIN checkpoints then
 * counting those of both JOINs, and a cancellation at every JOIN checkpoint
 * with two keys at the later JOIN on the loading route. For a JOIN with two
 * keys over six cold rows, a work-limit stop at every JOIN checkpoint with the
 * cold input on the left on the seal route and a cancellation at every one
 * with it on the right on the loading route, and a cancellation at every
 * REDUCE checkpoint of a COUNT after such a JOIN with the cold input on the
 * left on the seal route. For a one-key JOIN followed by a two-key JOIN over
 * six cold rows, a work-limit stop at every checkpoint of either JOIN with the
 * cold input on the left on the seal route and a cancellation at every one
 * with it on the right on the loading route. Each lands at k, returns the stop
 * code with a report naming it, publishes no head, returns the governor to its
 * value before the STEP, and after a reset STEP returns 0 with the
 * uncontrolled image. Some of the cancelled sessions are destroyed without a
 * reset. The scan runs its rows within one public call; parked at its first
 * EAGAIN return after the last row, a session refuses wl_session_try_destroy,
 * and after a cancellation its STEP ends and it is destroyed with no
 * reservation left. A resident controlled JOIN, which the cold one reuses, and
 * the CONSOLIDATE after it run across many public calls: a cancellation
 * requested at every EAGAIN return of such a STEP ends it as cancelled with
 * every reservation returned, or, once requested after its last poll, lets it
 * complete; a cancelled session is destroyed at once or, after a reset, STEPs
 * to the uncontrolled image. Parked inside the JOIN that reads the copy of a
 * cold right input, with and without an equality FILTER before it, a session
 * refuses wl_session_try_destroy, and after a cancellation its STEP ends with
 * every reservation returned; with the FILTER, and after a JOIN of the
 * resident input with itself, parked at the STEP's first return, before the
 * scan began, it also refuses wl_session_try_destroy, and its STEP either ends
 * cancelled with every reservation returned or resumes and completes; parked
 * inside that earlier JOIN, before the scan began, it refuses
 * wl_session_try_destroy and its STEP ends cancelled with every reservation
 * returned; an allocation that JOIN cannot make, with one key, with two and
 * before a later JOIN with two keys, with one and with two keys after the
 * FILTER, and with one and with two keys after a JOIN of the resident input
 * with itself, fails the STEP with ENOMEM, with every reservation returned, as
 * does an allocation that earlier JOIN cannot make, before the scan. A
 * cancellation requested from inside a spill read, an injected read fault and
 * governor denials at the admission points of the attempt are checked the same
 * way, the denials with wl_session_budget_denied, for the projection, the SUM,
 * the filtered JOIN, the grouped COUNT after a JOIN and the JOIN of a cold
 * right input, the cancellation and the fault also after the FILTER and after
 * a JOIN of the resident input with itself, the denials of the filtered JOIN
 * over six rows and those of the COUNT over the four-column input on the seal
 * route only, those of the JOIN of a four-column cold right input on both
 * routes, after the FILTER on the seal route, where some come before the scan
 * began and in the case run none at the scan's scratch, and after a JOIN of
 * the resident input with itself on both routes, where likewise some come
 * before the scan began, inside the earlier JOIN, and are not counted as the
 * scan's or the later JOIN's; some SUM and JOIN denials come after the REDUCE
 * or the JOIN started, some COUNT denials inside the REDUCE after the JOIN,
 * and for those a denial after WRITER_END is not told apart from them. For
 * every admitted case the first STEP prepays exactly the resolution work that
 * a closed form over the plan's prefix and REDUCE gives, none for a cold right
 * input, which the scan reads whole. A full STEP of the projection, the SUM,
 * the filtered JOIN, the grouped COUNT after a JOIN, the JOIN of a cold right
 * input, with and without the FILTER before it and after a JOIN of the
 * resident input with itself, the JOINs with two keys of a cold left and a
 * cold right input over 20 rows and, with either, a one-key JOIN followed by a
 * two-key JOIN over 20 rows consumes the same work on the seal and the loading
 * route, and a limit one unit below it stops the STEP. Within the rows no
 * action evaluates more than 64 cells, and no resolution action charges more
 * than 256 units.
 *
 * Aggregates also: a SUM that overflows returns ERANGE on both sessions on
 * both routes, publishes nothing and returns the governor to its value before
 * the STEP. The controlled route reads every row before its REDUCE starts, so
 * a read fault injected after the reads of the uncontrolled route, which stops
 * at the overflowing row, returns EIO controlled while the uncontrolled STEP
 * returns ERANGE. The least free memory at which a STEP succeeds is larger
 * controlled than uncontrolled for a scalar COUNT over 200 rows and for a JOIN
 * over 200 rows: the scan's output is held beside the REDUCE's or the JOIN's
 * state.
 *
 * JOINs also: a right input with rows from program facts and from inserts made
 * before the seal or load is joined whole on both routes; a STEP before the
 * seal or load makes either one return WL_COLUMNAR_SPILL_BUSY, and after it an
 * insert into the right input returns ENOTSUP.
 *
 * The later_maps and edb_head runs cover terminal integer expressions
 * and chained heads over sealed and loaded inputs.
 * Both sessions refuse a SUM over a JOIN, a cold
 * right input after an equality FILTER on its JOIN key, a COUNT after a later
 * JOIN that reads a cold right input, a JOIN with no key, a JOIN with no key
 * after a one-key JOIN with the cold input on the left and after a two-key
 * JOIN with it on the right, and a COUNT after a two-key JOIN that follows a
 * one-key JOIN, with the cold input on either side. With a right filter and a
 * cold right input they also refuse the rule with the filter after a prefix,
 * with the filter on the JOIN that reads the cold input, with two keys at the
 * earlier JOIN or at the cold one and with the cold input at the first JOIN,
 * and with no prefix and one key a comparison that the planner emits as a
 * FILTER after the JOINs. Of two cold inputs of one JOIN, both seals are
 * admitted under control in either order, and the STEP gives what the
 * uncontrolled session with both sealed gives (see Both below); of the input
 * of a JOIN with itself and the cold right input of a later JOIN, both are
 * admitted too, in either order, two copies are scanned, and the STEP gives
 * what the uncontrolled session with both sealed gives. A later JOIN of a cold
 * right input whose left key is a STRING column, against the cold input's
 * INT64 key, is admitted at seal and begin uncontrolled and fails its STEP
 * with ENOTSUP, and is refused at seal and begin under control; the parser
 * refuses such a rule, so the key comes from an edited plan. Over a resident
 * input declared but never inserted, the earlier JOIN's output has no column,
 * and the STEP returns ENOTSUP on both sessions, the controlled one before the
 * scan with every reservation returned. A controlled SNAPSHOT before any STEP
 * and after a STEP refused for its delta callback evaluates over a cold
 * projection and over a cold right input, delivering what the uncontrolled
 * SNAPSHOT delivers; after a stopped STEP it returns ENOTSUP, as in a resident
 * controlled session; each time the STEP then completes and a SNAPSHOT
 * delivers; while an attempt is parked the SNAPSHOT returns EBUSY. A STEP or a
 * SNAPSHOT with a delta callback set before any STEP returns ENOTSUP on both
 * sessions, and the uncontrolled SNAPSHOT before any STEP delivers rows. A
 * STEP after a callback was set and cleared following a completed STEP
 * completes without an attempt, the inputs being frozen; a callback set while
 * an attempt is parked is ignored, as in a resident controlled session.
 *
 * Right filters: with no prefix and one key at every JOIN, a JOIN of the
 * resident input before or after the one that reads a cold right input may
 * carry a right filter, a constant in its right input. The corpus has an INT64
 * constant at the earlier JOIN over 6 and 20 cold rows, one that no resident
 * row matches, two filtered JOINs before the cold one, a filtered JOIN after
 * it and a STRING constant from program facts, each compared with the
 * uncontrolled session and, with generated rows, with the sessions that keep
 * both inputs resident. With the earlier JOIN filtered, both stops at every
 * scan checkpoint on both routes, a work-limit stop at every JOIN checkpoint
 * on the seal route and a cancellation at every one on the loading route, the
 * parks in the earlier JOIN and in the one that reads the copy, an allocation
 * that a JOIN cannot make, also with the filtered JOIN after the cold one, the
 * read cancellation, the read fault and the denials on both routes, on the
 * seal route also with the filtered JOIN after the cold one, behave as without
 * the filter; the full STEP consumes the same work on both routes, the STRING
 * left key from an edited plan is refused under control, and over a resident
 * input never inserted the STEP returns ENOTSUP on both sessions.
 *
 * Twice, run with the argument "twice": two JOINs of a rule or more may read a
 * cold right input, which is scanned once, every such JOIN reading the copy.
 * The corpus has two such JOINs with no prefix over 8 and 20 cold rows, after
 * the resident input's prefix, after a JOIN of the resident input with itself
 * and with one between them, and three such JOINs; two keys at the first and
 * at the second; a right filter at an earlier JOIN of the resident input; a
 * second JOIN that no row matches; and STRING keys from program facts, each
 * compared with the uncontrolled session and, with generated rows, with the
 * sessions that keep both inputs resident. Both stops at every scan checkpoint
 * on both routes, a work-limit stop at every JOIN checkpoint on the seal route
 * and a cancellation at every one on the loading route, parks after the scan
 * and in the first and a later JOIN of the copy, an allocation that the first
 * or a later one cannot make, the read cancellation, the read fault and the
 * denials on both routes behave as with one such JOIN; the full STEP consumes
 * the same work on both routes; a STRING left key at the later JOIN from an
 * edited plan is refused under control; and over a first input never inserted
 * both sessions return an empty result unless a JOIN needs the absent
 * input on its right, which fails STEP in both sessions.
 *
 * Self, run with the argument "self": the rule's first input may be the cold
 * input itself, which one JOIN or more of the rule read again as their right
 * input; the scan of the first input installs its prefix's rows, and the input
 * is scanned a second time, whole, into the copy, at the first JOIN that reads
 * it. The corpus has a JOIN of the copy right after the VARIABLE over 8 and 20
 * cold rows, over a three-column input, with a projected head, on the first
 * column of both atoms, with a constant and an arithmetic head column and with
 * two keys over skewed rows, on which the second key is checked to reject rows
 * that the first alone pairs; after an equality FILTER over 9 and 20 rows,
 * followed by a second JOIN of the copy, by a JOIN of a resident input and
 * after one; two JOINs of the copy; a JOIN of a resident input before the one
 * of the copy, which has one key or two, and after it; from program facts, a
 * triangle, whose last JOIN has two keys, a STRING key and, from an edited
 * plan, a permuting MAP over the first input; a COUNT, a MIN and a MAX after
 * the JOIN and a COUNT after the FILTER; over cold rows whose keys repeat, the
 * JOIN, the JOIN on the first column, a COUNT, a MIN and a MAX, each row of
 * the first input then joining several rows of the copy; and empty inputs.
 * Each case is compared with the uncontrolled session and with the sessions
 * that keep the input resident, and checks that the scan of the first input
 * comes first, that the copy is scanned once, that every JOIN starts, that the
 * first scan prepays its prefix's resolution work and the second none, and
 * which raw route the uncontrolled session took. Both stops at every
 * checkpoint of the two scans on both routes, without and with the FILTER,
 * landing inside the scan of the copy too, a work-limit stop at every JOIN
 * checkpoint on the seal route and a cancellation at every one on the loading
 * route, a cancellation at every REDUCE checkpoint of the COUNT, parks in the
 * JOIN of the copy, in the REDUCE after it, in a later JOIN of the copy, in
 * one after a resident JOIN and in that resident JOIN, an allocation that a
 * JOIN cannot make, also with two keys, a cancellation from inside a spill
 * read and a read fault, in the scan of the first input and in that of the
 * copy, and the governor denials, some of them inside the scan of the copy, at
 * its output and at its reader, behave as for one scan; the full STEP consumes
 * the same work on both routes; a STRING left key at a later JOIN of the copy
 * from an edited plan is refused under control while the uncontrolled STEP
 * returns ENOTSUP; and of the input of the self-JOIN and a cold input of a
 * later JOIN, both are admitted under control in either order, and two copies
 * are scanned. Both sessions refuse a SUM after it, a constant
 * in the copy's input, a comparison that the planner emits after the JOIN, and
 * an assignment between the atoms, which it emits as a FILTER and a MAP after
 * the JOIN.
 *
 * Both, run with the argument "both": the rule's first input and the right
 * input of its first JOIN may be two different cold inputs, sealed or loaded
 * in either order and each by either route, an input with no rows only loaded,
 * but for the one order and route refused below; the scan of the first input
 * installs its prefix's rows, and the other input is scanned whole into the
 * copy at that JOIN, which later JOINs of it read too. The corpus has that
 * JOIN over 6 and 20 cold rows, with a projected head, over a four-column
 * right input, with a constant and an arithmetic head column and with two keys
 * over skewed rows of the first input, on which the second key is checked to
 * reject rows that the first alone pairs; after an equality FILTER over 9 and
 * 20 cold rows, and followed by a second JOIN of the copy; two and three JOINs
 * of the copy; a COUNT, a MIN and a MAX after the JOIN, a COUNT after the
 * FILTER and a COUNT over cold rows that repeat; from program facts, STRING
 * keys and, from an edited plan, a permuting MAP over the first input; empty
 * inputs, one or both; and the first input read again beside the other, by a
 * JOIN of the other and then of the first over 8 and 20 cold rows, by a JOIN
 * of the first with itself and then of the other, and by JOINs of the other,
 * the first and the other in turns over 8 and 20 cold rows. Each case is
 * compared with the uncontrolled session and with the sessions that keep both
 * inputs resident, and checks that the scan of the first input comes first,
 * that the copy is scanned once, or once at each change of input when the
 * JOINs read the two inputs in turns, that every JOIN starts, that the first
 * scan prepays its prefix's resolution work and the second none, and which raw
 * route the uncontrolled session took. With either input sealed first, both
 * stops at every checkpoint of the two scans with the second input sealed or
 * loaded, without and with the FILTER, landing inside the scan of the copy
 * too, a work-limit stop at every JOIN checkpoint on the seal route and a
 * cancellation at every one, with two JOINs of the copy, on the loading route,
 * a cancellation at every REDUCE checkpoint of the COUNT, parks in the JOIN of
 * the copy, in the REDUCE after it and in a later JOIN of the copy, an
 * allocation that a JOIN cannot make, also with two keys and in a later JOIN,
 * a cancellation from inside a spill read and a read fault, in the scan of the
 * first input and in that of the copy, and the governor denials, some of them
 * inside the scan of the copy, at its output and at its reader, behave as for
 * one scan; the full STEP consumes the same work on both routes; and a STRING
 * left key at a later JOIN of the copy from an edited plan is refused under
 * control, the right input sealed second or first, while the uncontrolled STEP
 * returns ENOTSUP. The repeated right input can be sealed or loaded
 * first while the left input is empty and will be loaded next.
 *
 * Turns, run with the arguments "turns" and "turns_last", one per seal order:
 * over two cold inputs whose JOINs read them in turns, stops at every
 * checkpoint of the scans of the first input and of each copy, cancelled and
 * at the work limit, sealed and, for a JOIN of the other and then of the
 * first, loaded; a work-limit stop at every JOIN checkpoint of that case and a
 * cancellation at every one of the JOINs of the other, the first and the
 * other; a park in, and an allocation that cannot be made by, the JOIN after
 * the last change of input; a drop of the held copy that fails once, at each
 * change of input and at RELEASE, after which the STEP completes; a
 * cancellation and a fault at the first spill read of the scan of the second
 * copy and, with the first input sealed first, of the third; the governor
 * denials; and the same work on both routes.
 *
 * Snapshot, run with the argument "snapshot": after a completed STEP, a
 * controlled SNAPSHOT over a cold projection, a cold-left JOIN, a COUNT after
 * it, a cold right input, one read by two JOINs, a self-JOIN and two cold
 * inputs in either order, each sealed and loaded, is stopped by a work limit
 * of one unit and of one unit below its work, which then admits it, by a
 * cancellation at the first checkpoint of each of its five phases, by an
 * allocation that fails first or second, by a writer held on the head and by a
 * governor reservation leaving no room. Each returns its code with no row
 * delivered, the registry and every reservation unchanged and no active
 * attempt, and the retry delivers what the uncontrolled SNAPSHOT delivers.
 *
 * Evaluating, run with the argument "evaluating", and "evaluating_join",
 * "evaluating_count", "evaluating_right", "evaluating_twice",
 * "evaluating_self", "evaluating_both", "evaluating_both_last",
 * "evaluating_other_self", "evaluating_other_self_last",
 * "evaluating_alternate" and "evaluating_alternate_last" for one case each: a
 * controlled SNAPSHOT before any STEP evaluates a cold projection, a SUM over
 * a filtered scan, a JOIN after a FILTER, a cold-left JOIN and a COUNT after
 * it, a cold right input of a JOIN, one read by two JOINs, one read as the
 * first input too, two cold inputs, and two cold inputs whose JOINs read the
 * first again after the other and read them in turns, over 8 cold rows, with
 * the first sealed or loaded before the other and after it, the case that
 * reads them in turns sealed only when the first comes after the other, in a
 * fresh pair of sessions per stop. Over the sealed inputs it is cancelled and
 * stopped at the work limit at every checkpoint of the cold scan, the REDUCE
 * and the JOIN, and cancelled at every checkpoint of the observed transaction,
 * every seventh for the SUM and the filtered JOIN; over the loaded inputs it
 * is cancelled at every seventh checkpoint of the observed transaction. A
 * SNAPSHOT that passes more than twice the checkpoints of the observed
 * transaction of an unstopped one, and 4096 more, fails the test. Over both it
 * fails at the first and the second snapshot allocation and is denied with
 * room growing by 256 bytes until it succeeds. A stop before the publication
 * returns its code with no row delivered, no head row, the registry and every
 * reservation unchanged and no active attempt, and the STEP returns EBUSY; a
 * stop after it delivers the rows and returns its code or 0. After a reset a
 * SNAPSHOT that returned a code is retried and delivers what the uncontrolled
 * SNAPSHOT delivers; the STEP then completes and a SNAPSHOT of the completed
 * STEP delivers its heads. Work-limit stops at the checkpoints of the observed
 * transaction are not run.
 *
 * Programs, run with the arguments "third", "third_self", "third_registry",
 * "third_both_after", "third_both_mid", "third_right_two" and "general_step":
 * programs that the sixth bundle refused under control at the seal, each with
 * every input generated as 20 rows and compared with the uncontrolled session:
 * a cold right input read by the rule's second JOIN after a JOIN of a third,
 * resident input; a self-JOIN of the cold input with two resident inputs
 * between its JOINs; a second rule over a resident input beside a cold
 * projection and beside a cold JOIN, which make the registry larger than three
 * relations; a declared input with a side compound column, with and without
 * the compound made; two cold inputs with a resident third input after both
 * and between them, in either seal order; two cold right inputs of a rule over
 * a resident first input, in either seal order; and the two-EDB single-rule
 * seed shape. Each is sealed and loaded; its first STEP takes the general
 * observed transaction for the seed shape only and the composed attempt
 * otherwise; an evaluating SNAPSHOT before any STEP delivers what the
 * uncontrolled one delivers; a second STEP passes no checkpoint of a cold scan
 * or a JOIN. A cancellation and a work-limit stop at every cold scan
 * checkpoint, every second one with two cold inputs, and at every third JOIN
 * checkpoint, every one beside a second rule, return the stop's code with no
 * head row and every reservation unchanged; after a reset the STEP completes
 * with the uncontrolled heads and the reservations of a clean STEP. Over the
 * seed shape the stops also come at every checkpoint of the observed
 * transaction: a cancellation before the publication leaves no head row and
 * every reservation unchanged, one after it may let the STEP complete, and a
 * work-limit stop may hold bytes until the retry, each amount one that the
 * same program holds with every input resident at a work-limit stop of the
 * transaction. The governor denials, with room growing by 64 bytes until the
 * STEP succeeds, return ENOSPC; with a second rule over a resident input some
 * leave head rows, as many as a controlled STEP with every input resident
 * leaves at the same room. Over loaded inputs a cancellation inside a spill
 * read and a read fault return their codes with every reservation unchanged.
 *
 * Inline, run with the arguments "inline", "inline_both" and
 * "inline_both_last", each also with the suffix "_tail": a cold input with an
 * INLINE compound column `pair/2`, which the session holds as three physical
 * lanes with the int64 before it, read by a JOIN as the rule's first input,
 * alone, before a COUNT or a MIN and after a FILTER on a lane; as a right
 * input, alone, before a COUNT and on two keys over both lanes; by a
 * self-JOIN, alone and before a COUNT; and with two cold inputs, the INLINE
 * one the right input, the first input or both, and with the first input read
 * again beside it. Each is sealed and loaded, over two cold inputs in either
 * order and with the first input sealed or loaded, and compared with the
 * uncontrolled session. A cancellation and a work-limit stop at every cold
 * scan checkpoint on both routes, at every JOIN checkpoint and, before a
 * COUNT, at every REDUCE checkpoint return the stop's code with no head row
 * and every reservation unchanged, and after a reset the STEP gives the
 * uncontrolled heads. An allocation the JOIN of a cold right copy cannot make,
 * a cancellation inside a spill read and a read fault in the scan of the first
 * input and in that of the copy, and the governor denials behave as for an
 * input with no compound column; the full STEP consumes the same work on both
 * routes; and an evaluating SNAPSHOT is swept as in the evaluating runs.
 *
 * EDB heads, run with the arguments "edb_head" and "edb_head_stops_<program>",
 * the latter with "_cold" for a sealed c: programs whose head d is also an EDB
 * holding a base fact, in two-EDB programs that the seed route of the general
 * observed transaction takes: two FILTERs, a COUNT, a MIN, a self-JOIN and a
 * projection, resident, sealed and loaded, and two same-head rules with and
 * without FILTERs, resident. Each STEP, and a SNAPSHOT before it, equals the
 * uncontrolled one, and over resident inputs d is compared after each STEP of
 * a sequence that adds a base fact equal to a derived row, retracts the c row
 * that derives it, inserts it again and removes the base fact. A cancellation
 * at every third checkpoint of the observed transaction and, over a sealed c,
 * a cancellation and a work-limit stop at every cold scan and REDUCE
 * checkpoint return the stop's code with d as it was and every reservation
 * unchanged, or with the uncontrolled d once published; the governor denials
 * return ENOSPC the same way; a cancellation inside a spill read and a read
 * fault over a loaded c return their codes with d and every reservation
 * unchanged; and after each a reset and a STEP give the uncontrolled d and a
 * clean STEP's reservations. The two-head cases compare both outputs across
 * cancellation, work limits and retry. A two-EDB JOIN whose head is not an EDB passes no checkpoint of the
 * observed transaction.
 *
 * Not checked here: more than one worker; a MAP whose lanes, or a REDUCE whose
 * group keys and operand, exceed one quantum of resolution lanes; a work-limit
 * stop requested between public calls, which the control does not accept while
 * an attempt is active; the loading calls under the control, which neither
 * meters nor cancels them; the least free memory at which an aggregate after a
 * JOIN succeeds; a work-limit stop at every checkpoint of such an aggregate's
 * REDUCE; stops at the scan and JOIN checkpoints before it, which are not run
 * for this shape; a FLOAT or unsigned column carried through the JOIN to the
 * aggregate; the least free memory at which the JOIN of a cold right input
 * succeeds, whose copy is held until the attempt releases it after the final
 * CONSOLIDATE; and, for a JOIN with two keys, a MAP before it, a FLOAT or
 * unsigned key, an allocation failure inside a later one, the read fault, the
 * cancellation inside a spill read, the parked STEP and the governor denials;
 * and, for a cold right input after the resident input's prefix, a MAP that
 * the planner emits before the JOIN, a REDUCE other than a grouped COUNT, the
 * governor denials on the loading route, the least free memory at which a STEP
 * succeeds and the amount of work that the scan's type lanes charge, which
 * only the parity of the two routes and a stop one unit lower check; and, for
 * a cold right input after a JOIN of the resident input with itself, a REDUCE,
 * a MAP that the planner emits between the JOINs, an earlier JOIN with a
 * projection over a resident input never inserted, a key type other than INT64
 * and STRING declared on the resident input, which carries no column types
 * once inserted in the cases tried, a work-limit stop at every JOIN checkpoint
 * on the loading route and a cancellation at every one on the seal route, the
 * least free memory at which a STEP succeeds and an insert into the resident
 * input after the seal; and, for a cold input read as the rule's first input
 * and again as a right input, a single scan for both, the least free memory at
 * which a STEP succeeds, which holds the first scan's output beside the copy
 * when the copy's JOIN is the rule's first, a park between the two scans,
 * which run within one public call, a MAP that the planner emits between JOINs
 * of the copy, an aggregate after a later JOIN, a FLOAT or unsigned key and a
 * cold input read by JOINs of two rules; and, for two cold inputs of one rule,
 * the least free memory at which a STEP succeeds, which holds the first scan's
 * output beside the copy, a park between the two scans, a MAP that the planner
 * emits between JOINs of the copy, an aggregate after a later JOIN and a FLOAT
 * or unsigned key; and, for the programs above, stops inside an evaluating
 * SNAPSHOT of them and a third cold input; and, for an INLINE compound column,
 * a nested compound or a STRING lane inside one, which the declarations tried
 * do not construct, an allocation failure inside the JOIN of a cold first
 * input, and a cold input whose column names are not positional. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/session_options.h"
#include "../wirelog/wirelog.h"
#include "test_tmpdir.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The join-batch rows set WIRELOG_JOIN_BATCH_BYTES around session creation;
 * the Windows CRT has no setenv or unsetenv. */
#ifdef _WIN32
static int
wl_test_setenv_(const char *name, const char *value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, value);
}

static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#define setenv wl_test_setenv_
#define unsetenv wl_test_unsetenv_
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s [%s]\n", \
                                      __FILE__, __LINE__, #x, where); \
                                  abort(); } } while (0)

static const char *where = "";

/* ---- spill fault hooks --------------------------------------------------- */

static unsigned read_fault;
static uint64_t read_ios; /* Spill reads seen, faulted or not. */
static bool read_cancel;
static wl_evaluation_control_t *read_cancel_control;

bool
wl_columnar_spill_test_allocation(void)
{
    return false;
}

int
wl_columnar_spill_test_io(bool writing, uint64_t offset, size_t *length)
{
    (void)offset; (void)length;
    if (writing) return 0;
    if (read_cancel && read_cancel_control) {
        read_cancel = false;
        wl_evaluation_control_request_cancel(read_cancel_control);
    }
    ++read_ios;
    if (read_fault && --read_fault == 0) return EIO;
    return 0;
}

/* ---- sessions ------------------------------------------------------------ */

typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_columnar_memory_governor_ref_t *governor;
    wl_evaluation_control_t *control;
    wl_session_t *s;   /* controlled */
    wl_session_t *raw; /* uncontrolled */
    const wl_plan_op_t *saved_ops; /* The planner's ops of an edited rule. */
    uint32_t saved_count;
} fixture_t;

/* Set before fixture(): edit the first rule from VARIABLE, FILTER,
 * MAP[2,0], CONSOLIDATE to VARIABLE, MAP[1,2,0], FILTER, MAP[1,2],
 * CONSOLIDATE. The FILTER's column col2 then names the source's col0. */
static int plan_edit; /* 1 FILTER after MAP, 2 MAP before REDUCE, 3 MAP
                       * before JOIN, 4 a STRING key at a later JOIN,
                       * 5 a wide MAP followed by 256 identity MAPs. */
static wl_plan_op_t edited_ops[261];
static uint32_t identity_indices[] = {0, 1, 2};
static uint32_t wide_permute[1024] = {1, 2, 0};
static uint32_t edit_permute[3] = {1, 2, 0}, edit_project[2] = {1, 2};
static uint32_t edit_swap[2] = {1, 0}, edit_group[1] = {1};
static uint8_t reduce_expr[7]; /* VAR, length 4, "col0". */
static const char *const edit_left_keys[1] = {"col0"};
static const char *const edit_string_keys[1] = {"col2"};
static uint32_t edit_join_project[3] = {1, 0, 3};

#define BUDGET (UINT64_C(4) * 1024 * 1024)

static const char *
spill_dir(void)
{
    const char *d = getenv("TMPDIR");
    return d && *d ? d : test_tmpdir();
}

static wl_session_t *
spill_session(fixture_t *f, wl_evaluation_control_t *control)
{
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    options.memory_governor = f->governor;
    options.spill_directory = spill_dir();
    options.spill_quota_bytes = UINT64_C(4) * 1024 * 1024;
    options.spill_max_row_bytes = 1024;
    options.spill_join_batch_bytes = 96;
    options.spill_join_index_bytes =
        sizeof(wl_columnar_memory_reservation_t) + 16;
    wl_session_t *s = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f->plan, 1,
        &options, &s));
    CHECK(!wl_session_load_facts(s, f->program));
    return s;
}

static void
fixture(fixture_t *f, const char *text)
{
    memset(f, 0, sizeof(*f));
    wirelog_error_t error;
    f->program = wirelog_parse_string(text, &error);
    CHECK(f->program && !wl_plan_from_program(f->program, &f->plan));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = BUDGET, .usable_bytes = BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
        .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
        .status = WL_COLUMNAR_MEMORY_OK,
    };
    f->governor = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(f->governor);
    CHECK(!wl_evaluation_control_create(UINT64_C(1000000000), &f->control));
    if (plan_edit == 2) {
        /* VARIABLE, REDUCE(group col0, sum col1), CONSOLIDATE becomes
         * VARIABLE, MAP[1,0], REDUCE(group col1, sum col0), CONSOLIDATE. */
        wl_plan_relation_t *rp =
            (wl_plan_relation_t *)&f->plan->strata[0].relations[0];
        CHECK(rp->op_count == 3 && rp->ops[1].op == WL_PLAN_OP_REDUCE &&
            rp->ops[1].group_by_count == 1 &&
            rp->ops[1].group_by_indices[0] == 0 &&
            rp->ops[1].agg_expr.size == sizeof(reduce_expr) &&
            !memcmp(rp->ops[1].agg_expr.data + 3, "col1", 4));
        f->saved_ops = rp->ops;
        f->saved_count = rp->op_count;
        memcpy(reduce_expr, rp->ops[1].agg_expr.data, sizeof(reduce_expr));
        reduce_expr[6] = '0';
        edited_ops[0] = rp->ops[0];
        edited_ops[1] = (wl_plan_op_t){.op = WL_PLAN_OP_MAP,
                                       .project_count = 2,
                                       .project_indices = edit_swap};
        edited_ops[2] = rp->ops[1];
        edited_ops[2].group_by_indices = edit_group;
        edited_ops[2].agg_expr.data = reduce_expr;
        edited_ops[3] = rp->ops[2];
        rp->ops = edited_ops;
        rp->op_count = 4;
        plan_edit = 0;
    }
    if (plan_edit == 3) {
        /* VARIABLE, JOIN(col1 = col0, project 0,1,3), CONSOLIDATE becomes
         * VARIABLE, MAP[1,0], JOIN(col0 = col0, project 1,0,3),
         * CONSOLIDATE. */
        wl_plan_relation_t *rp =
            (wl_plan_relation_t *)&f->plan->strata[0].relations[0];
        CHECK(rp->op_count == 3 && rp->ops[1].op == WL_PLAN_OP_JOIN &&
            rp->ops[1].key_count == 1 &&
            !strcmp(rp->ops[1].left_keys[0], "col1") &&
            rp->ops[1].project_count == 3 &&
            rp->ops[1].project_indices[0] == 0 &&
            rp->ops[1].project_indices[1] == 1 &&
            rp->ops[1].project_indices[2] == 3);
        f->saved_ops = rp->ops;
        f->saved_count = rp->op_count;
        edited_ops[0] = rp->ops[0];
        edited_ops[1] = (wl_plan_op_t){.op = WL_PLAN_OP_MAP,
                                       .project_count = 2,
                                       .project_indices = edit_swap};
        edited_ops[2] = rp->ops[1];
        edited_ops[2].left_keys = edit_left_keys;
        edited_ops[2].project_indices = edit_join_project;
        edited_ops[3] = rp->ops[2];
        rp->ops = edited_ops;
        rp->op_count = 4;
        plan_edit = 0;
    }
    if (plan_edit == 4) {
        /* VARIABLE, JOIN, JOIN(col4 = col0), CONSOLIDATE: the later JOIN's
         * left key becomes col2, the first input's STRING column, against
         * the cold input's INT64 key. */
        wl_plan_relation_t *rp =
            (wl_plan_relation_t *)&f->plan->strata[0].relations[0];
        CHECK(rp->op_count == 4 && rp->ops[1].op == WL_PLAN_OP_JOIN &&
            !rp->ops[1].project_count && rp->ops[2].op == WL_PLAN_OP_JOIN &&
            rp->ops[2].key_count == 1 &&
            !strcmp(rp->ops[2].left_keys[0], "col4"));
        f->saved_ops = rp->ops;
        f->saved_count = rp->op_count;
        for (uint32_t i = 0; i < 4; i++) edited_ops[i] = rp->ops[i];
        edited_ops[2].left_keys = edit_string_keys;
        rp->ops = edited_ops;
        plan_edit = 0;
    }
    if (plan_edit) {
        /* The plan is the test's own: edit it before any session reads it. */
        wl_plan_relation_t *rp =
            (wl_plan_relation_t *)&f->plan->strata[0].relations[0];
        CHECK(rp->op_count == 4 && rp->ops[1].op == WL_PLAN_OP_FILTER &&
            rp->ops[2].op == WL_PLAN_OP_MAP &&
            rp->ops[2].project_count == 2);
        f->saved_ops = rp->ops;
        f->saved_count = rp->op_count;
        edited_ops[0] = rp->ops[0];
        edited_ops[1] = (wl_plan_op_t){.op = WL_PLAN_OP_MAP,
                                       .project_count = plan_edit == 5 ?
                                           1024 : 3,
                                       .project_indices = plan_edit == 5 ?
                                           wide_permute : edit_permute};
        uint32_t at = 2;
        if (plan_edit == 5) {
            for (unsigned i = 0; i < 256; i++)
                edited_ops[at++] = (wl_plan_op_t){.op = WL_PLAN_OP_MAP,
                                                  .project_count = 3,
                                                  .project_indices =
                                                      identity_indices};
        }
        edited_ops[at++] = rp->ops[1];
        edited_ops[at++] = (wl_plan_op_t){.op = WL_PLAN_OP_MAP,
                                          .project_count = 2,
                                          .project_indices = edit_project};
        edited_ops[at++] = rp->ops[3];
        rp->ops = edited_ops;
        rp->op_count = at;
        plan_edit = 0;
    }
    f->s = spill_session(f, f->control);
    f->raw = spill_session(f, NULL);
}

static uint64_t
reserved(const fixture_t *f)
{
    return wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f->governor));
}

static void
fixture_destroy(fixture_t *f)
{
    CHECK(!wl_session_try_destroy(&f->s));
    wl_session_destroy(f->raw);
    wl_evaluation_control_release(f->control);
    if (f->saved_ops) {
        wl_plan_relation_t *rp =
            (wl_plan_relation_t *)&f->plan->strata[0].relations[0];
        rp->ops = f->saved_ops;
        rp->op_count = f->saved_count;
    }
    wl_plan_free(f->plan);
    wirelog_program_free(f->program);
    CHECK(reserved(f) == 0);
    wl_columnar_memory_governor_ref_release(f->governor);
}

/* ---- images -------------------------------------------------------------- */

#define MAX_ROWS 64
#define MAX_COLS 72

typedef struct {
    uint32_t count, width;
    wirelog_column_type_t types[MAX_COLS];
    int64_t rows[MAX_ROWS][MAX_COLS];
} image_t;

static int
row_cmp(const void *a, const void *b)
{
    return memcmp(a, b, MAX_COLS * sizeof(int64_t));
}

/* Absent and empty heads both read as zero rows. */
static void
image_of(wl_session_t *s, const char *head, image_t *m)
{
    memset(m, 0, sizeof(*m));
    const col_rel_t *r = session_find_rel((wl_col_session_t *)s, head);
    if (!r) return;
    CHECK(r->nrows <= MAX_ROWS && r->ncols <= MAX_COLS);
    m->count = r->nrows;
    m->width = r->nrows ? r->ncols : 0;
    for (uint32_t c = 0; r->nrows && r->column_types && c < r->ncols; c++)
        m->types[c] = r->column_types[c];
    for (uint32_t i = 0; i < r->nrows; i++)
        for (uint32_t c = 0; c < r->ncols; c++)
            m->rows[i][c] = col_rel_get(r, i, c);
    qsort(m->rows, m->count, sizeof(m->rows[0]), row_cmp);
}

static bool
image_equal(const image_t *a, const image_t *b)
{
    return a->count == b->count && a->width == b->width &&
           !memcmp(a->types, b->types, sizeof(a->types)) &&
           !memcmp(a->rows, b->rows, a->count * sizeof(a->rows[0]));
}

/* ---- snapshots ----------------------------------------------------------- */

extern void (*wl_columnar_session_test_snapshot_checkpoint)(
    wl_evaluation_control_t *, unsigned, size_t);
extern int wl_columnar_session_test_snapshot_allocation;

typedef struct {
    uint64_t rows, hash;
} capture_t;

/* Counts the delivered rows and sums a hash of each name and row, which
 * does not depend on the order of delivery. */
static void
capture_tuple(const char *name, const int64_t *v, uint32_t width, void *data)
{
    capture_t *c = data;
    uint64_t h = UINT64_C(1469598103934665603);
    for (const char *p = name; *p; p++)
        h = (h ^ (unsigned char)*p) * UINT64_C(1099511628211);
    h = (h ^ width) * UINT64_C(1099511628211);
    for (uint32_t i = 0; i < width; i++)
        h = (h ^ (uint64_t)v[i]) * UINT64_C(1099511628211);
    c->rows++;
    c->hash += h * UINT64_C(0x9e3779b97f4a7c15) | 1;
}

/* ---- hooks --------------------------------------------------------------- */

static uint64_t checkpoints;
static uint64_t stop_at; /* 1-based checkpoint ordinal; 0 disables. */
static int stop_mode;    /* 1 cancel, 2 work limit. */
static int stop_child;   /* Count a child's checkpoints instead: 1 REDUCE,
                          * 2 JOIN. */
static bool stop_hit;
static uint64_t reduce_checkpoints, join_checkpoints;
/* JOIN checkpoints before the scan of a cold right input began. */
static uint64_t joins_before_right;
/* JOIN attempt allocations made before the scan of a cold right input
 * began, latched at its first checkpoint while counting down from a bound
 * that no run reaches. */
#define JOIN_ALLOCATION_BOUND 1000000000
static int allocations_before_right = -1;

static wl_columnar_cold_scan_attempt_phase_t last_phase;
static bool right_scan_seen; /* A checkpoint of a JOIN right input's scan. */
static uint64_t right_scans; /* Scans of a JOIN right input that ended. */
/* JOIN attempts started; at the start of number `join_latch`, the JOIN
 * checkpoints and the JOIN attempt allocations made before it. */
static uint64_t join_starts, join_latch, joins_before_latch;
static int allocations_before_latch = -1;
/* Cold scan checkpoints and spill reads before the scan of a cold right
 * input began; in the self cases the scan of the first input came first. */
static uint64_t checkpoints_before_right, reads_before_right;
/* Set: at the first checkpoint of a cold right input's scan, arm the
 * cancellation that the next spill read requests. */
static bool right_read_cancel;
/* The copy, counted from 1, at the first checkpoint of whose scan the
 * counts before the scan of a cold right input are latched; set for the
 * runs that follow, not cleared by hooks_clear. */
static uint64_t right_latch = 1;
static bool right_latched;

static uint64_t cell_consumed, cell_run;

/* Within ROWS, the cell checkpoints of one action see the same consumed
 * work, its prepaid cells, and so does the next action's opening checkpoint:
 * a run never exceeds one action's cell bound plus that one. */
static void
cell_bound(wl_evaluation_control_t *control,
    const wl_columnar_cold_scan_attempt_t *a)
{
    uint64_t consumed = 0;
    if (a->phase != WL_COLUMNAR_COLD_SCAN_ATTEMPT_ROWS ||
        wl_evaluation_control_test_active_consumed(control, a->attempt_id,
        &consumed)) {
        cell_run = 0;
        return;
    }
    cell_run = consumed == cell_consumed ? cell_run + 1 : 1;
    cell_consumed = consumed;
    /* 64 is the documented bound, independent of the macro under test. */
    CHECK(WL_COLUMNAR_COLD_SCAN_ACTION_CELLS == 64u && cell_run <= 65u);
}

static uint64_t resolve_consumed;
static bool resolve_seen;
/* Prepaid resolution work, seen at the SCRATCH of the scan of the first
 * input and of the scan of a right input. */
static uint64_t decode_work, right_decode_work;

/* Each resolution action, a name byte run, a sizing step or a prepayment,
 * charges at most one quantum including the sizing step's own unit. */
static void
resolve_bound(wl_evaluation_control_t *control,
    const wl_columnar_cold_scan_attempt_t *a)
{
    uint64_t consumed = 0;
    if (a->phase != WL_COLUMNAR_COLD_SCAN_ATTEMPT_RESOLVE ||
        wl_evaluation_control_test_active_consumed(control, a->attempt_id,
        &consumed)) {
        resolve_seen = false;
        return;
    }
    if (resolve_seen) CHECK(consumed - resolve_consumed <= 256u);
    resolve_consumed = consumed;
    resolve_seen = true;
}

static void
cold_checkpoint(wl_evaluation_control_t *control,
    const wl_columnar_cold_scan_attempt_t *a)
{
    last_phase = a->phase;
    if (a->right && !right_latched && right_scans + 1 == right_latch) {
        right_latched = true;
        joins_before_right = join_checkpoints;
        checkpoints_before_right = checkpoints;
        reads_before_right = read_ios;
        if (right_read_cancel) {
            right_read_cancel = false;
            read_cancel = true;
        }
        if (wl_columnar_join_test_attempt_fail_allocation >= 0)
            allocations_before_right = JOIN_ALLOCATION_BOUND -
                wl_columnar_join_test_attempt_fail_allocation;
    }
    right_scan_seen |= a->right;
    right_scans += a->right &&
        a->phase == WL_COLUMNAR_COLD_SCAN_ATTEMPT_WRITER_END;
    if (!stop_mode) {
        cell_bound(control, a);
        resolve_bound(control, a);
    }
    if (a->phase == WL_COLUMNAR_COLD_SCAN_ATTEMPT_SCRATCH) {
        if (a->right) right_decode_work = a->decode_work;
        else decode_work = a->decode_work;
    }
    if (++checkpoints != stop_at || !stop_mode || stop_child) return;
    stop_hit = true;
    if (stop_mode == 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
}

/* The controlled REDUCE that consumes the scan's output (#2301). */
static void
reduce_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)phase;
    (void)progress;
    if (++reduce_checkpoints != stop_at || !stop_mode || stop_child != 1)
        return;
    stop_hit = true;
    if (stop_mode == 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
}

/* The controlled JOIN that consumes the scan's output (#2301). Phase 3 is
 * passed once by each JOIN attempt, as it starts. */
static void
join_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (phase == 3 && ++join_starts == join_latch) {
        joins_before_latch = join_checkpoints;
        if (wl_columnar_join_test_attempt_fail_allocation >= 0)
            allocations_before_latch = JOIN_ALLOCATION_BOUND -
                wl_columnar_join_test_attempt_fail_allocation;
    }
    if (++join_checkpoints != stop_at || !stop_mode || stop_child != 2)
        return;
    stop_hit = true;
    if (stop_mode == 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
}

static void
hooks_clear(void)
{
    checkpoints = 0;
    reduce_checkpoints = 0;
    join_checkpoints = 0;
    joins_before_right = 0;
    checkpoints_before_right = 0;
    reads_before_right = 0;
    right_read_cancel = false;
    decode_work = 0;
    right_decode_work = 0;
    stop_at = 0;
    stop_mode = 0;
    stop_hit = false;
    last_phase = WL_COLUMNAR_COLD_SCAN_ATTEMPT_INERT;
    resolve_seen = false;
    right_scan_seen = false;
    right_latched = false;
    right_scans = 0;
    join_starts = 0;
    joins_before_latch = 0;
}

/* The bound turns a livelock into a prompt CHECK failure. */
static int
until_done(wl_session_t *s)
{
    for (unsigned i = 0; i < 200000; i++) {
        int rc = wl_session_step(s);
        if (rc != EAGAIN)
            return rc;
    }
    CHECK(false);
    return EIO;
}

/* ---- inputs -------------------------------------------------------------- */

typedef enum { VIA_SEAL, VIA_LOAD } via_t;

typedef struct {
    const char *name;
    const char *text;
    const char *cold;     /* The input sealed or loaded. */
    uint32_t width;       /* Its declared width; 0 seals program facts. */
    uint32_t rows;        /* Generated rows. */
    const char *ops;      /* Op order of the cold rule: VFMC... */
    int edit;             /* 1 FILTER after a permuting MAP, 2 a permuting
                           * MAP before the REDUCE, 3 before the JOIN. */
    const char *head;
    const char *head2; /* A second head to compare, or NULL. */
    const char *right; /* A resident input filled in both sessions. */
    uint32_t right_width, right_rows;
    uint32_t right_fan; /* Nonzero: right row i is (i % fan, i). */
    bool cold_right; /* A JOIN of the rule, after the left input's
                      * MAP/FILTER prefix if any, reads the cold input as
                      * its right input; `right`, if set, is then the
                      * rule's resident left. */
    uint32_t cold_fan; /* Nonzero: each JOIN key of the left input matches
                        * this many cold rows, and the COUNT counts them. */
    bool skew; /* Odd rows of `right` match the cold rows on the first JOIN
                * key only; see fill_fan. */
    int later; /* The rule's last JOIN, after the one that reads the cold
                * input, has two keys; each head row's second column is
                * then even (1) or equal to its first (2). */
    bool second; /* The JOIN that reads the cold right input comes after
                  * one or more JOINs of the resident left input with
                  * itself. */
    bool twice; /* Two JOINs of the rule or more read the cold input as
                 * their right input. */
    uint32_t self; /* Nonzero: the rule's first input is the cold input,
                    * which this many of its JOINs read again as their
                    * right input. */
    uint32_t self_fan; /* Nonzero: cold row i is (i % self_fan, i, ...). */
    bool self_skew; /* The cold rows are skewed as `right`'s are; see
                     * fill_fan. */
    bool both; /* With cold_right: `right`, the rule's first input, is a
               * cold input too, sealed or loaded with the other one. */
    uint32_t copies; /* Nonzero, with both: the JOINs of the rule read the
                      * two inputs as their right inputs in turns, and the
                      * copies scanned, one at each change of input, number
                      * this many. */
    bool inl; /* A cold input has an INLINE compound column; only the runs
               * whose arguments begin with "inline" take the case. */
} qcase_t;

/* A self case or a both case: the rule's first input is cold, and the
 * scan of the copy of its cold right input follows the scan of that
 * input. */
#define PAIRED(c) ((c)->self || (c)->both)

static int64_t
cell(uint32_t row, uint32_t col)
{
    return (int64_t)((row * 7u + col * 3u) % 13u);
}

/* With skew, row i holds cell(i, 0), then cell(i, 1) + i % 2 modulo 13,
 * then i in every further column. A generated cold row j holds a, a + 3,
 * a + 6 and so on modulo 13, with a = cell(j, 0), so an even row i matches
 * the cold rows with its first column on two keys, an odd one on the first
 * key only. */
static void
gen_row(int64_t *row, uint32_t i, uint32_t width, uint32_t fan, bool skew)
{
    for (uint32_t c = 0; c < width; c++)
        row[c] = fan ? (c ? (int64_t)i : (int64_t)(i % fan)) :
            !skew || !c ? cell(i, c) :
            c == 1 ? (cell(i, 1) + (int64_t)(i % 2)) % 13 : (int64_t)i;
}

static void
fill_fan(fixture_t *f, const char *name, uint32_t width, uint32_t rows,
    uint32_t fan, bool skew, bool both)
{
    int64_t row[MAX_COLS];
    for (uint32_t i = 0; i < rows; i++) {
        gen_row(row, i, width, fan, skew);
        CHECK(!wl_session_insert(f->s, name, row, 1, width));
        if (both) CHECK(!wl_session_insert(f->raw, name, row, 1, width));
    }
}

static void
fill(fixture_t *f, const char *name, uint32_t width, uint32_t rows,
    bool both)
{
    fill_fan(f, name, width, rows, 0, false, both);
}

/* The rows that load() appends: those of fill_fan with these. */
static uint32_t load_fan;
static bool load_skew;

static wl_columnar_spill_status_t
load(wl_session_t *s, const char *name, uint32_t width, uint32_t rows)
{
    wl_columnar_spill_status_t st = wl_columnar_session_begin_cold_input(s,
            name);
    if (st != WL_COLUMNAR_SPILL_OK) return st;
    int64_t chunk[3 * MAX_COLS];
    for (uint32_t i = 0; i < rows; i += 3) {
        uint32_t n = rows - i < 3 ? rows - i : 3;
        for (uint32_t r = 0; r < n; r++)
            gen_row(&chunk[r * width], i + r, width, load_fan, load_skew);
        st = wl_columnar_session_append_cold_input(s, name, chunk, n, width);
        if (st != WL_COLUMNAR_SPILL_OK) return st;
    }
    return wl_columnar_session_finish_cold_input(s, name);
}

/* Sealing clears the session's lazy name hash and the next STEP admits it
 * again. Rebuild it before a test takes its governor baseline, so that the
 * baseline holds the registry and a STEP adds only what it still owns. */
static void
registry_hash(fixture_t *f)
{
    (void)session_find_rel((wl_col_session_t *)f->s, "");
    (void)session_find_rel((wl_col_session_t *)f->raw, "");
}

/* In a both case: whether the rule's first input is sealed or loaded
 * before the other cold input, and by which route. */
static bool both_left_first = true;
static via_t both_left_via = VIA_SEAL;

/* Seal an input filled in both sessions, or load it, in both. */
static void
cold_input(fixture_t *f, const char *name, uint32_t width, uint32_t rows,
    uint32_t fan, bool skew, via_t via)
{
    if (via == VIA_SEAL) {
        CHECK(wl_columnar_session_seal_join_input(f->raw, name, NULL,
            NULL) == WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_seal_join_input(f->s, name, NULL,
            NULL) == WL_COLUMNAR_SPILL_OK);
        return;
    }
    load_fan = fan;
    load_skew = skew;
    CHECK(load(f->raw, name, width, rows) == WL_COLUMNAR_SPILL_OK);
    CHECK(load(f->s, name, width, rows) == WL_COLUMNAR_SPILL_OK);
    load_fan = 0;
    load_skew = false;
}

/* Fill both sessions and seal or load the cold input in both; in a both
 * case also the rule's first input. Every input sealed is filled before
 * the first seal or load, which ends the inserts. */
static void
prepare(fixture_t *f, const qcase_t *c, via_t via)
{
    if (c->right && (!c->both || both_left_via == VIA_SEAL))
        fill_fan(f, c->right, c->right_width, c->right_rows, c->right_fan,
            c->skew, true);
    if (via == VIA_SEAL)
        fill_fan(f, c->cold, c->width, c->rows, c->self_fan, c->self_skew,
            true);
    if (c->both && both_left_first)
        cold_input(f, c->right, c->right_width, c->right_rows, c->right_fan,
            c->skew, both_left_via);
    cold_input(f, c->cold, c->width, c->rows, c->self_fan, c->self_skew, via);
    if (c->both && !both_left_first)
        cold_input(f, c->right, c->right_width, c->right_rows, c->right_fan,
            c->skew, both_left_via);
    registry_hash(f);
}

static void
expect_heads(fixture_t *f, const qcase_t *c)
{
    image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
    CHECK(a && b);
    const char *heads[2] = {c->head, c->head2};
    for (int h = 0; h < 2; h++) {
        if (!heads[h]) continue;
        image_of(f->s, heads[h], a);
        image_of(f->raw, heads[h], b);
        if (!image_equal(a, b))
            fprintf(stderr, "%s: %s rows %u vs %u\n", where, heads[h],
                a->count, b->count);
        CHECK(image_equal(a, b));
    }
    free(a);
    free(b);
}

static uint32_t
head_rows(wl_session_t *s, const char *head)
{
    const col_rel_t *r = session_find_rel((wl_col_session_t *)s, head);
    return r ? r->nrows : 0;
}

/* After a completed STEP, a controlled SNAPSHOT reads the published heads
 * without an attempt over a cold input: it delivers every head row and what
 * the uncontrolled SNAPSHOT delivers, passes no cold scan, JOIN or REDUCE
 * checkpoint, moves no raw cold counter and returns every reservation. */
static void
snapshot_check(fixture_t *f)
{
    uint64_t heads = 0;
    for (uint32_t si = 0; si < f->plan->stratum_count; si++)
        for (uint32_t ri = 0; ri < f->plan->strata[si].relation_count; ri++)
            heads += head_rows(f->s, f->plan->strata[si].relations[ri].name);
    uint64_t scans = wl_columnar_ops_test_raw_cold_scans;
    uint64_t aggregates = wl_columnar_ops_test_raw_cold_aggregates;
    uint64_t joins = wl_columnar_join_test_raw_cold_joins;
    uint64_t rights = wl_columnar_join_test_raw_cold_right_joins;
    uint64_t join_aggregates = wl_columnar_join_test_raw_cold_join_aggregates;
    uint64_t before = reserved(f);
    capture_t a = {0, 0}, b = {0, 0};
    hooks_clear();
    CHECK(!wl_session_snapshot(f->s, capture_tuple, &a));
    CHECK(!checkpoints && !join_checkpoints && !reduce_checkpoints);
    CHECK(wl_columnar_ops_test_raw_cold_scans == scans &&
        wl_columnar_ops_test_raw_cold_aggregates == aggregates &&
        wl_columnar_join_test_raw_cold_joins == joins &&
        wl_columnar_join_test_raw_cold_right_joins == rights &&
        wl_columnar_join_test_raw_cold_join_aggregates == join_aggregates);
    CHECK(reserved(f) == before);
    CHECK(!wl_session_snapshot(f->raw, capture_tuple, &b));
    if (a.rows != b.rows || a.hash != b.hash || a.rows != heads)
        fprintf(stderr, "%s: snapshot rows %llu, uncontrolled %llu, heads "
            "%llu\n", where, (unsigned long long)a.rows,
            (unsigned long long)b.rows, (unsigned long long)heads);
    CHECK(a.rows == heads && a.rows == b.rows && a.hash == b.hash);
}

/* ---- corpus -------------------------------------------------------------- */

static char wide_text[2][8192];

static void
append_text(char **p, size_t *left, const char *format, unsigned value,
    bool comma)
{
    int n = snprintf(*p, *left, "%s", comma ? "," : "");
    CHECK(n >= 0 && (size_t)n < *left);
    *p += n; *left -= (size_t)n;
    n = snprintf(*p, *left, format, value);
    CHECK(n >= 0 && (size_t)n < *left);
    *p += n; *left -= (size_t)n;
}

/* 70 columns: a projected row is more cells than one action evaluates, and
 * with two FILTERs the prefix decode costs more than one quantum. */
static const char *
wide_program(int filters)
{
    char *p = wide_text[filters - 1];
    size_t left = sizeof(wide_text[0]);
    const char *parts[] = {".decl c(", ")\n.decl out(", ")\nout(", ") :- c(",
                           filters == 1 ? "), c0 > 2.\n"
                           : "), c0 > 2, c1 < 9.\n"};
    for (int part = 0; part < 4; part++) {
        append_text(&p, &left, parts[part], 0, false);
        for (unsigned i = 0; i < 70; i++)
            append_text(&p, &left, part < 2 ? "c%u:int64" : "c%u",
                part == 2 ? 69 - i : i, i != 0);
    }
    append_text(&p, &left, parts[4], 0, false);
    return wide_text[filters - 1];
}

#define PROJECTION ".decl c(x:int64,y:int64)\n" \
        ".decl out(y:int64,x:int64)\n" \
        "out(y,x) :- c(x,y), x > 1.\n"

#define THREE ".decl c(x:int64,y:int64,z:int64)\n.decl out(z:int64,x:int64)\n"

#define INLINE_JOIN ".decl c(i:int64,p:pair/2 inline)\n" \
        ".decl r(x:int64,z:int64)\n.decl out(i:int64,z:int64)\n"
#define RIGHT_INLINE ".decl a(x:int64,y:int64)\n" \
        ".decl c(y:int64,p:pair/2 inline)\n"
#define SELF_INLINE ".decl c(i:int64,p:pair/2 inline)\n"

static qcase_t qcases[] = {
    {"projection", PROJECTION, "c", 2, 20, "VFMC", 0, "out", NULL},
    {"two_filters", THREE "out(z,x) :- c(x,y,z), z < 9, x != 4.\n", "c", 3,
     20, "VFFMC", 0, "out", NULL},
    {"filter_after_map", THREE "out(z,x) :- c(x,y,z), z < 9.\n", "c", 3, 20,
     "VMFMC", 1, "out", NULL},
    {"empty", PROJECTION, "c", 2, 0, "VFMC", 0, "out", NULL},
    {"all_filtered", ".decl c(x:int64,y:int64)\n.decl out(y:int64)\n"
     "out(y) :- c(x,y), x > 100.\n", "c", 2, 20, "VFMC", 0, "out", NULL},
    {"wide", NULL, "c", 70, 4, "VFMC", 0, "out", NULL},
    {"wide_two_filters", NULL, "c", 70, 4, "VFFMC", 0, "out", NULL},
    {"strings", ".decl c(x:int64,s:symbol)\n.decl out(s:symbol,x:int64)\n"
     "c(1,\"a\"). c(2,\"b\"). c(3,\"c\").\n"
     "out(s,x) :- c(x,s), x > 1.\n", "c", 0, 0, "VFMC", 0, "out", NULL},
    {"second_stratum", ".decl c(x:int64,y:int64)\n"
     ".decl out(y:int64,x:int64)\n.decl top(x:int64)\n"
     "out(y,x) :- c(x,y), x > 1.\ntop(x) :- out(y,x).\n", "c", 2,
     20, "VFMC", 0, "out", "top"},
#define AGG ".decl c(x:int64,y:int64)\n"
    {"count_grouped", AGG ".decl out(x:int64,n:int64)\n"
     "out(x,count(y)) :- c(x,y).\n", "c", 2, 20, "VRC", 0, "out", NULL},
    {"sum_filtered", AGG ".decl out(x:int64,n:int64)\n"
     "out(x,sum(y)) :- c(x,y), x > 1.\n", "c", 2, 20, "VFRC", 0, "out", NULL},
    {"min_grouped", AGG ".decl out(x:int64,n:int64)\n"
     "out(x,min(y)) :- c(x,y).\n", "c", 2, 20, "VRC", 0, "out", NULL},
    {"max_swapped", AGG ".decl out(n:int64,y:int64)\n"
     "out(max(x),y) :- c(x,y).\n", "c", 2, 20, "VRC", 0, "out", NULL},
    {"count_scalar", AGG ".decl out(n:int64)\n"
     "out(count(y)) :- c(x,y).\n", "c", 2, 20, "VRC", 0, "out", NULL},
    {"sum_scalar_empty", AGG ".decl out(n:int64)\n"
     "out(sum(y)) :- c(x,y).\n", "c", 2, 0, "VRC", 0, "out", NULL},
    {"sum_few", AGG ".decl out(x:int64,n:int64)\n"
     "out(x,sum(y)) :- c(x,y), x > 1.\n", "c", 2, 6, "VFRC", 0, "out", NULL},
    {"count_few", AGG ".decl out(n:int64)\n"
     "out(count(y)) :- c(x,y).\n", "c", 2, 6, "VRC", 0, "out", NULL},
    {"count_many", AGG ".decl out(n:int64)\n"
     "out(count(y)) :- c(x,y).\n", "c", 2, 200, "VRC", 0, "out", NULL},
    {"string_key", ".decl c(s:symbol,y:int64)\n.decl out(s:symbol,n:int64)\n"
     "c(\"a\",1). c(\"b\",2). c(\"a\",3).\n"
     "out(s,sum(y)) :- c(s,y).\n", "c", 0, 0, "VRC", 0, "out", NULL},
    {"filter_reduce", THREE "out(z,count(x)) :- c(x,y,z), y > 2.\n",
     "c", 3, 20, "VFRC", 0, "out", NULL},
    {"map_before_reduce", AGG ".decl out(x:int64,n:int64)\n"
     "out(x,sum(y)) :- c(x,y).\n", "c", 2, 20, "VMRC", 2, "out", NULL},
    {"count_all_filtered", AGG ".decl out(n:int64)\n"
     "out(count(y)) :- c(x,y), x > 100.\n", "c", 2, 20, "VFRC", 0, "out",
     NULL},
#define JOIN2 ".decl c(x:int64,y:int64)\n.decl r(y:int64,z:int64)\n"
#define JOIN3 ".decl c(x:int64,y:int64,w:int64)\n.decl r(y:int64,z:int64)\n"
    {"pair_join", JOIN2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- c(x,y), r(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "r", 2, 20},
    {"filter_join", JOIN3 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y,w), w = 7, r(y,z).\n", "c", 3, 20, "VFJFMC", 0, "out",
     NULL, "r", 2, 20},
    {"string_join", ".decl c(x:int64,s:symbol)\n.decl r(s:symbol,z:int64)\n"
     ".decl out(x:int64,z:int64)\n"
     "c(1,\"a\"). c(2,\"b\"). c(3,\"a\"). c(4,\"d\").\n"
     "r(\"a\",10). r(\"b\",20). r(\"a\",30).\n"
     "out(x,z) :- c(x,s), r(s,z).\n", "c", 0, 0, "VJC", 0, "out", NULL},
    {"empty_right", JOIN2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- c(x,y), r(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "r", 2, 0},
    {"all_filtered_join", JOIN3 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y,w), w = 100, r(y,z).\n", "c", 3, 20, "VFJFMC", 0,
     "out", NULL, "r", 2, 20},
    {"pair_few", JOIN2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- c(x,y), r(y,z).\n", "c", 2, 6, "VJC", 0, "out", NULL,
     "r", 2, 13},
    {"filter_few", JOIN3 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y,w), w = 7, r(y,z).\n", "c", 3, 6, "VFJFMC", 0, "out",
     NULL, "r", 2, 13},
    {"map_join", JOIN2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- c(x,y), r(y,z).\n", "c", 2, 20, "VMJC", 3, "out", NULL,
     "r", 2, 20},
    {"pair_many", JOIN2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- c(x,y), r(y,z).\n", "c", 2, 200, "VJC", 0, "out", NULL,
     "r", 2, 2},
    {"count_join", JOIN2 ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y), r(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "r", 2, 20},
    {"count_join_few", JOIN2 ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y), r(y,z).\n", "c", 2, 6, "VJRC", 0, "out",
     NULL, "r", 2, 13},
    {"fanout_count", JOIN2 ".decl out(x:int64,n:int64)\n"
     "out(x,count(y)) :- c(x,y), r(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "r", 2, 39, 13},
    {"min_join_filtered", JOIN3 ".decl out(x:int64,n:int64)\n"
     "out(x,min(z)) :- c(x,y,w), w = 7, r(y,z).\n", "c", 3, 20, "VFJFRC", 0,
     "out", NULL, "r", 2, 20},
    {"count_wide_join", ".decl c(x:int64,y:int64,a:int64,b:int64)\n"
     ".decl r(y:int64,z:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y,a,b), r(y,z).\n", "c", 4, 10, "VJRC", 0,
     "out", NULL, "r", 2, 20},
    {"max_join_post_filter", JOIN2 ".decl out(x:int64,n:int64)\n"
     "out(x,max(z)) :- c(x,y), r(y,z), z > 3.\n", "c", 2, 20, "VJFRC", 0,
     "out", NULL, "r", 2, 20},
    {"count_scalar_empty_right", JOIN2 ".decl out(n:int64)\n"
     "out(count(z)) :- c(x,y), r(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "r", 2, 0},
    {"max_post_filter_absent", JOIN2 ".decl out(x:int64,n:int64)\n"
     "out(x,max(z)) :- c(x,y), r(y,z), z > 3.\n", "c", 2, 20, "VJFRC", 0,
     "out", NULL, "r", 2, 0},
    {"min_join_absent", JOIN3 ".decl out(x:int64,n:int64)\n"
     "out(x,min(z)) :- c(x,y,w), w = 7, r(y,z).\n", "c", 3, 20, "VFJFRC", 0,
     "out", NULL, "r", 2, 0},
    {"string_group_absent", ".decl c(x:int64,y:int64)\n"
     ".decl r(y:int64,s:symbol)\n.decl out(s:symbol,n:int64)\n"
     "out(s,count(x)) :- c(x,y), r(y,s).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "r", 2, 0},
    {"string_group_join", ".decl c(x:int64,s:symbol)\n"
     ".decl r(s:symbol,z:int64)\n.decl out(s:symbol,n:int64)\n"
     "c(1,\"a\"). c(2,\"b\"). c(3,\"a\"). c(4,\"d\").\n"
     "r(\"a\",10). r(\"b\",20). r(\"a\",30).\n"
     "out(s,count(z)) :- c(x,s), r(s,z).\n", "c", 0, 0, "VJRC", 0, "out",
     NULL},
#define KEYS2 ".decl c(x:int64,y:int64)\n.decl r(x:int64,y:int64,z:int64)\n"
#define KEYS3 ".decl c(x:int64,y:int64,w:int64)\n" \
        ".decl r(x:int64,y:int64,z:int64)\n"
    {"composite_join", KEYS2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y), r(x,y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "r", 3, 20, .skew = true},
    {"composite_few", KEYS2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y), r(x,y,z).\n", "c", 2, 6, "VJC", 0, "out", NULL,
     "r", 3, 13, .skew = true},
    {"composite_filter_after", KEYS2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y), r(x,y,z), z > 3.\n", "c", 2, 20, "VJFMC", 0,
     "out", NULL, "r", 3, 20, .skew = true},
    {"composite_scan_prefix", KEYS3 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y,w), w = 7, r(x,y,z).\n", "c", 3, 20, "VFJFMC", 0,
     "out", NULL, "r", 3, 20, .skew = true},
    {"composite_count", KEYS2 ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y), r(x,y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "r", 3, 20, .skew = true},
    {"composite_count_few", KEYS2 ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y), r(x,y,z).\n", "c", 2, 6, "VJRC", 0, "out",
     NULL, "r", 3, 13, .skew = true},
    {"composite_max_prefix", KEYS3 ".decl out(x:int64,n:int64)\n"
     "out(x,max(z)) :- c(x,y,w), w = 7, r(x,y,z).\n", "c", 3, 20, "VFJFRC",
     0, "out", NULL, "r", 3, 20, .skew = true},
    {"composite_empty_right", KEYS2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y), r(x,y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "r", 3, 0, .skew = true},
    {"composite_then_join", KEYS2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- c(x,y), r(x,y,v), r(v,z,u).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "r", 3, 20, .skew = true},
    /* A later JOIN with two keys. The JOIN on x alone or on its second
     * key alone would also pair a row of `r` with a row of the other
     * parity, whose last column differs. */
    {"later_keys_join", KEYS2 ".decl out(v:int64,u:int64)\n"
     "out(v,u) :- c(x,y), r(x,w,v), r(x,w,u).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "r", 3, 20, .skew = true, .later = 2},
    {"later_keys_few", KEYS2 ".decl out(v:int64,u:int64)\n"
     "out(v,u) :- c(x,y), r(x,w,v), r(x,w,u).\n", "c", 2, 6, "VJJC", 0,
     "out", NULL, "r", 3, 13, .skew = true, .later = 2},
    {"later_keys_scan_prefix", KEYS3 ".decl out(v:int64,u:int64)\n"
     "out(v,u) :- c(x,y,w), w = 7, r(x,p,v), r(x,p,u).\n", "c", 3, 20,
     "VFJJFMC", 0, "out", NULL, "r", 3, 20, .skew = true, .later = 2},
    {"later_keys_empty_right", KEYS2 ".decl out(v:int64,u:int64)\n"
     "out(v,u) :- c(x,y), r(x,w,v), r(x,w,u).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "r", 3, 0, .skew = true, .later = 2},
    {"composite_later_keys", KEYS2 ".decl out(v:int64,u:int64)\n"
     "out(v,u) :- c(x,y), r(x,y,v), r(x,y,u).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "r", 3, 20, .skew = true, .later = 2},
    /* The later JOIN's first key is the cold input's second column. */
    {"later_cold_key", ".decl c(x:int64,y:int64)\n"
     ".decl r(a:int64,b:int64,c:int64)\n.decl out(v:int64,u:int64)\n"
     "c(1,2). c(3,5).\n"
     "r(2,5,7). r(5,2,7). r(5,3,8). r(6,2,9). r(5,4,6).\n"
     "out(v,u) :- c(x,y), r(y,w,v), r(w,y,u).\n", "c", 0, 0, "VJJC", 0,
     "out", NULL, .later = 2},
#define PERMUTED \
        ".decl c(x:int64,s:symbol)\n.decl r(s:symbol,x:int64,z:int64)\n" \
        "c(1,\"a\"). c(1,\"b\"). c(2,\"a\"). c(3,\"c\").\n" \
        "r(\"a\",1,10). r(\"b\",2,20). r(\"a\",2,30). r(\"c\",3,40).\n" \
        "r(\"b\",1,50). r(\"c\",1,60).\n"
    {"composite_permuted", PERMUTED ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,s), r(s,x,z).\n", "c", 0, 0, "VJC", 0, "out", NULL},
    {"composite_permuted_count", PERMUTED ".decl out(s:symbol,n:int64)\n"
     "out(s,count(z)) :- c(x,s), r(s,x,z).\n", "c", 0, 0, "VJRC", 0, "out",
     NULL},
    {"composite_permuted_later", PERMUTED ".decl out(z:int64,u:int64)\n"
     "out(z,u) :- c(x,s), r(s,x,z), r(s,x,u).\n", "c", 0, 0, "VJJC", 0,
     "out", NULL, .later = 2},
#define RIGHT2 ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
    {"right_pair", RIGHT2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true},
    {"right_project", RIGHT2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true},
    {"right_few", RIGHT2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 6, "VJC", 0, "out", NULL,
     "a", 2, 13, 0, true},
    {"right_many", RIGHT2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 200, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true},
    {"right_wide", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,p:int64,q:int64,z:int64)\n"
     ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(y,p,q,z).\n", "c", 4, 10, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true},
    {"right_left_absent", RIGHT2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 0, 0, true},
    {"right_string", ".decl a(x:int64,s:symbol)\n"
     ".decl c(s:symbol,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,\"a\"). a(2,\"b\"). a(3,\"a\"). a(4,\"d\").\n"
     "c(\"a\",10). c(\"b\",20). c(\"a\",30).\n"
     "out(x,z) :- a(x,s), c(s,z).\n", "c", 0, 0, "VJC", 0, "out", NULL,
     NULL, 0, 0, 0, true},
#define RIGHT_AGG RIGHT2 ".decl out(x:int64,n:int64)\n"
    {"right_count", RIGHT_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n", "c",
     2, 20, "VJRC", 0, "out", NULL, "a", 2, 20, 0, true},
    {"right_count_few", RIGHT_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n",
     "c", 2, 6, "VJRC", 0, "out", NULL, "a", 2, 13, 0, true},
    {"right_count_scalar", RIGHT2 ".decl out(n:int64)\n"
     "out(count(z)) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "a", 2, 20, 0, true},
    {"right_min", RIGHT_AGG "out(x,min(z)) :- a(x,y), c(y,z).\n", "c", 2,
     20, "VJRC", 0, "out", NULL, "a", 2, 20, 0, true},
    {"right_max_filter", RIGHT_AGG
     "out(x,max(z)) :- a(x,y), c(y,z), z > 3.\n", "c", 2, 20, "VJFRC", 0,
     "out", NULL, "a", 2, 20, 0, true},
    {"right_fanout", RIGHT_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n", "c",
     2, 39, "VJRC", 0, "out", NULL, "a", 2, 20, 0, true, 3},
    {"right_count_absent_left", RIGHT_AGG
     "out(x,count(z)) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "a", 2, 0, 0, true},
    {"right_max_absent_left", RIGHT_AGG
     "out(x,max(z)) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJRC", 0, "out",
     NULL, "a", 2, 0, 0, true},
    {"right_string_group", ".decl a(x:int64,k:int64)\n"
     ".decl c(k:int64,s:symbol)\n.decl out(s:symbol,n:int64)\n"
     "a(1,1). a(2,2). a(3,1). a(4,4).\n"
     "c(1,\"p\"). c(2,\"q\"). c(1,\"r\"). c(5,\"p\").\n"
     "out(s,count(x)) :- a(x,k), c(k,s).\n", "c", 0, 0, "VJRC", 0, "out",
     NULL, NULL, 0, 0, 0, true},
#define RIGHT_KEYS ".decl a(x:int64,y:int64)\n" \
        ".decl c(x:int64,y:int64,z:int64)\n"
    {"right_composite", RIGHT_KEYS ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(x,y,z).\n", "c", 3, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .skew = true},
    {"right_composite_few", RIGHT_KEYS ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(x,y,z).\n", "c", 3, 6, "VJC", 0, "out", NULL,
     "a", 2, 13, 0, true, .skew = true},
    {"right_composite_filter_after", RIGHT_KEYS ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(x,y,z), z > 3.\n", "c", 3, 20, "VJFMC", 0,
     "out", NULL, "a", 2, 20, 0, true, .skew = true},
    {"right_composite_count", RIGHT_KEYS ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- a(x,y), c(x,y,z).\n", "c", 3, 20, "VJRC", 0, "out",
     NULL, "a", 2, 20, 0, true, .skew = true},
    {"right_composite_max", RIGHT_KEYS ".decl out(x:int64,n:int64)\n"
     "out(x,max(z)) :- a(x,y), c(x,y,z).\n", "c", 3, 20, "VJRC", 0, "out",
     NULL, "a", 2, 20, 0, true, .skew = true},
    {"right_composite_left_absent", RIGHT_KEYS ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(x,y,z).\n", "c", 3, 20, "VJC", 0, "out", NULL,
     "a", 2, 0, 0, true, .skew = true},
    {"right_composite_then_join", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), c(x,y,z), a(z,v,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .skew = true},
#define RIGHT_LATER ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(x:int64,y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
    /* A later JOIN with two keys: the cold rows give p, which only the
     * even rows of `a` hold beside x. */
    {"right_later_keys", RIGHT_LATER
     "out(x,u) :- a(x,y,w), c(x,p,q), a(x,p,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .skew = true, .later = 1},
    {"right_later_keys_few", RIGHT_LATER
     "out(x,u) :- a(x,y,w), c(x,p,q), a(x,p,u).\n", "c", 3, 6, "VJJC", 0,
     "out", NULL, "a", 3, 13, 0, true, .skew = true, .later = 1},
    {"right_later_keys_left_absent", RIGHT_LATER
     "out(x,u) :- a(x,y,w), c(x,p,q), a(x,p,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 0, 0, true, .skew = true, .later = 1},
    {"right_composite_later_keys", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(w:int64,u:int64)\n"
     "out(w,u) :- a(x,y,w), c(x,y,z), a(x,y,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .skew = true, .later = 2},
    /* The later JOIN's second key comes from the cold input's last column. */
    {"right_composite_cold_key", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(w:int64,u:int64)\n"
     "a(1,2,7). a(7,2,7). a(7,4,8). a(9,2,9).\n"
     "c(1,2,7).\n"
     "out(w,u) :- a(x,y,w), c(x,y,z), a(z,y,u).\n", "c", 0, 0, "VJJC", 0,
     "out", NULL, NULL, 0, 0, 0, true, .later = 2},
    {"right_composite_permuted", ".decl a(x:int64,s:symbol)\n"
     ".decl c(s:symbol,x:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,\"a\"). a(1,\"b\"). a(2,\"a\"). a(3,\"c\").\n"
     "c(\"a\",1,10). c(\"b\",2,20). c(\"a\",2,30). c(\"c\",3,40).\n"
     "c(\"b\",1,50). c(\"c\",1,60).\n"
     "out(x,z) :- a(x,s), c(s,x,z).\n", "c", 0, 0, "VJC", 0, "out", NULL,
     NULL, 0, 0, 0, true},
    /* A cold right input after the left input's FILTER. The generated
     * cold row j is (7j % 13, (7j + 3) % 13), and the left rows that pass
     * the FILTER have keys that 2, 1, 0 and 1 cold rows hold, or none. */
#define RIGHT_PREFIX ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(y:int64,z:int64)\n" \
        "a(1,0,7). a(2,7,7). a(3,5,7). a(4,1,8). a(5,12,7). a(6,99,7).\n"
    {"right_after_filter_join", RIGHT_PREFIX ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 20, "VFJFMC", 0,
     "out", NULL, NULL, 0, 0, 0, true},
    {"right_after_filter_few", RIGHT_PREFIX ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 6, "VFJFMC", 0,
     "out", NULL, NULL, 0, 0, 0, true},
    {"right_after_filter_wide", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(y:int64,p:int64,q:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,0,7). a(2,7,7). a(3,5,7). a(4,1,8).\n"
     "out(x,z) :- a(x,y,w), w = 7, c(y,p,q,z).\n", "c", 4, 10, "VFJFMC", 0,
     "out", NULL, NULL, 0, 0, 0, true},
    {"right_after_filter_count", RIGHT_PREFIX ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 20, "VFJFRC",
     0, "out", NULL, NULL, 0, 0, 0, true},
    {"right_after_filter_then_join", RIGHT_PREFIX
     ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), w = 7, c(y,z), a(z,v,u).\n", "c", 2, 20,
     "VFJJFMC", 0, "out", NULL, NULL, 0, 0, 0, true},
    /* A permuting MAP before the JOIN, from an edited plan: the copy keeps
     * the cold input's columns in their order. */
    {"right_after_map", RIGHT2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VMJC", 3, "out", NULL,
     "a", 2, 20, 0, true},
    /* Two keys after the FILTER: the cold row j holds (7j % 13,
     * (7j + 3) % 13, (7j + 6) % 13), and a(4,9,7) matches the cold row
     * (4,7,10) on its first key only. */
    {"right_composite_after_filter", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,8,7). a(7,10,7). a(4,9,7). a(2,9,8).\n"
     "out(x,z) :- a(x,y,w), w = 7, c(x,y,z).\n", "c", 3, 20, "VFJFMC", 0,
     "out", NULL, NULL, 0, 0, 0, true},
    /* A cold right input read by a JOIN after one of the resident input
     * with itself. A generated resident row i is (7i % 13, (7i + 3) % 13,
     * (7i + 6) % 13), so over 13 rows or more every key of the first JOIN
     * finds a row, and every key of the cold JOIN one of the cold rows. */
#define RIGHT_SECOND ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
    {"right_second_self", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,v,u), c(v,z).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_few", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,v,u), c(v,z).\n", "c", 2, 6, "VJJC", 0,
     "out", NULL, "a", 3, 13, 0, true, .second = true},
    /* The cold JOIN's key from the first JOIN's left input. */
    {"right_second_left_key", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,v,u), c(w,z).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .second = true},
    /* Resident row 2 passes the FILTER, row 8 extends it and cold row 1
     * matches. */
    {"right_second_after_filter", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), w = 7, a(y,v,u), c(v,z).\n", "c", 2, 20, "VFJJFMC",
     0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_third", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,v,u), a(v,p,q), c(p,z).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_then_join", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,q:int64)\n"
     "out(x,q) :- a(x,y,w), a(y,v,u), c(v,z), a(z,p,q).\n", "c", 2, 20,
     "VJJJC",
     0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    /* Two keys at the cold JOIN: the cold row j holds (7j % 13,
    * (7j + 3) % 13, (7j + 6) % 13), as do the resident rows. */
    {"right_second_composite", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,u:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,v,u), c(v,u,z).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_composite_few", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,u:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,v,u), c(v,u,z).\n", "c", 3, 6, "VJJC", 0,
     "out", NULL, "a", 3, 13, 0, true, .second = true},
    {"right_second_composite_filter_after",
     ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,u:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,v,u), c(v,u,z), z > 3.\n", "c", 3, 20,
     "VJJFMC",
     0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_string", ".decl a(x:int64,y:int64,s:symbol)\n"
     ".decl c(s:symbol,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,2,\"p\"). a(2,3,\"q\"). a(3,1,\"p\"). a(2,5,\"r\").\n"
     "c(\"q\",10). c(\"p\",20). c(\"r\",30). c(\"p\",40).\n"
     "out(x,z) :- a(x,y,s), a(y,v,t), c(t,z).\n", "c", 0, 0, "VJJC", 0, "out",
     NULL, NULL, 0, 0, 0, true, .second = true},
    /* A constant in a resident JOIN's right input, which the planner emits
     * as a right filter of that JOIN. Only resident row 9, (11, 1, 4), has
     * a first JOIN partner (1, 4, 7) whose second column is 4, and cold row
     * 1, (7, 10), extends it. */
    {"right_second_filter", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,4,u), c(u,z).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .second = true},
    {"right_second_filter_few", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,4,u), c(u,z).\n", "c", 2, 6, "VJJC", 0,
     "out", NULL, "a", 3, 13, 0, true, .second = true},
    /* No resident row has 99 in its second column: the earlier JOIN's
     * output is empty, with its columns. */
    {"right_second_all_filtered", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,99,u), c(u,z).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .second = true},
    /* Two filtered JOINs: (11, 1, 4), (1, 4, 7), (7, 10, 0), cold (0, 3). */
    {"right_second_filter_third", RIGHT_SECOND
     "out(x,z) :- a(x,y,w), a(y,4,u), a(u,10,t), c(t,z).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    /* A filtered JOIN after the one that reads the cold input. */
    {"right_second_filter_then_join", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,t:int64)\n"
     "out(x,t) :- a(x,y,w), a(y,v,u), c(v,z), a(z,3,t).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .second = true},
    /* A STRING constant: a(2,3,"q") fails the filter, so (1,10) is not a
     * head row. */
    {"right_second_filter_string", ".decl a(x:int64,y:int64,s:symbol)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,2,\"p\"). a(2,3,\"q\"). a(2,4,\"p\"). a(3,1,\"p\").\n"
     "c(3,10). c(4,20). c(1,30).\n"
     "out(x,z) :- a(x,y,s), a(y,v,\"p\"), c(v,z).\n", "c", 0, 0, "VJJC", 0,
     "out", NULL, NULL, 0, 0, 0, true, .second = true},
    /* A cold right input read by two JOINs or more, which read one copy. A
     * generated row with first column r is (r, r + 3) in a two-column
     * input and (r, r + 3, r + 6) in a three-column one, modulo 13, so over
     * 13 rows or more every key finds a row. */
#define RIGHT_TWICE ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n" \
        ".decl out(x:int64,u:int64)\n"
#define RIGHT_TWICE3 ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
    {"right_twice", RIGHT_TWICE "out(x,u) :- a(x,y), c(y,z), c(z,u).\n", "c",
     2, 20, "VJJC", 0, "out", NULL, "a", 2, 20, 0, true, .twice = true},
    /* Over 8 cold rows, cold row 0, (0, 3), has the partner (3, 6). */
    {"right_twice_few", RIGHT_TWICE "out(x,u) :- a(x,y), c(y,z), c(z,u).\n",
     "c", 2, 8, "VJJC", 0, "out", NULL, "a", 2, 13, 0, true, .twice = true},
    /* Resident row 2, (1, 4, 7), passes the FILTER. */
    {"right_twice_after_filter", RIGHT_TWICE3
     "out(x,u) :- a(x,y,w), w = 7, c(y,z), c(z,u).\n", "c", 2, 20,
     "VFJJFMC", 0, "out", NULL, "a", 3, 20, 0, true, .twice = true},
    {"right_twice_second", RIGHT_TWICE3
     "out(x,u) :- a(x,y,w), a(y,v,t), c(v,z), c(z,u).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .second = true,
     .twice = true},
    /* A JOIN of the resident input between the two that read the copy. */
    {"right_twice_between", RIGHT_TWICE3
     "out(x,u) :- a(x,y,w), c(y,z), a(z,v,t), c(v,u).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .twice = true},
    {"right_thrice", RIGHT_TWICE
     "out(x,u) :- a(x,y), c(y,z), c(z,w), c(w,u).\n", "c", 2, 20, "VJJJC", 0,
     "out", NULL, "a", 2, 20, 0, true, .twice = true},
    /* Two keys at the first JOIN that reads the copy, and at the second. */
    {"right_twice_composite", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(y:int64,z:int64,v:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), c(y,w,v), c(v,z,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .twice = true},
    {"right_twice_keys_second", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(y:int64,z:int64,v:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), c(y,z,v), c(z,v,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .twice = true},
    /* Resident row 9, (11, 1, 4), has the filtered partner (1, 4, 7). */
    {"right_second_filter_twice", RIGHT_TWICE3
     "out(x,u) :- a(x,y,w), a(y,4,t), c(t,z), c(z,u).\n", "c", 2, 20,
     "VJJJC", 0, "out", NULL, "a", 3, 20, 0, true, .second = true,
     .twice = true},
    /* The second JOIN's two keys: no cold row (z, y) follows a cold row
     * (y, z), since 3 + 3 is not 0 modulo 13. */
    {"right_twice_all_filtered", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,y:int64)\n"
     "out(x,y) :- a(x,y), c(y,z), c(z,y).\n", "c", 2, 20, "VJJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .twice = true},
    /* STRING keys at both JOINs: 1 reaches "r" and 2 reaches "p". */
    {"right_twice_string", ".decl a(x:int64,s:symbol)\n"
     ".decl c(s:symbol,t:symbol)\n.decl out(x:int64,u:symbol)\n"
     "a(1,\"p\"). a(2,\"q\").\n"
     "c(\"p\",\"q\"). c(\"q\",\"r\"). c(\"r\",\"p\").\n"
     "out(x,u) :- a(x,s), c(s,t), c(t,u).\n", "c", 0, 0, "VJJC", 0, "out",
     NULL, NULL, 0, 0, 0, true, .twice = true},
    /* A cold input read as the rule's first input and again as the right
     * input of one JOIN or more, a self-JOIN: the first input's prefix and
     * then the whole input are scanned, the latter into the copy. A
     * generated row with first column r is (r, r + 3) or (r, r + 3, r + 6)
     * modulo 13, so every row of the first input finds a row of the copy. */
#define SELF2 ".decl c(x:int64,y:int64)\n.decl out(x:int64,z:int64)\n"
#define SELF3 ".decl c(x:int64,y:int64,w:int64)\n" \
        ".decl out(x:int64,z:int64)\n"
#define SELF_A ".decl c(x:int64,y:int64)\n.decl a(y:int64,z:int64)\n" \
        ".decl out(x:int64,u:int64)\n"
#define SELF_A3 ".decl c(x:int64,y:int64,w:int64)\n" \
        ".decl a(y:int64,u:int64)\n.decl out(x:int64,z:int64)\n"
#define SELF_COUNT ".decl c(x:int64,y:int64)\n.decl out(x:int64,n:int64)\n"
#define SELF_FACTS ".decl c(x:int64,y:int64)\n" \
        ".decl out(x:int64,y:int64,z:int64)\n" \
        "c(1,2). c(2,3). c(3,1). c(2,4). c(4,1). c(4,3).\n"
    {"self", SELF2 "out(x,z) :- c(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    /* Over 8 cold rows, cold row 0, (0, 3), has the partner (3, 6). */
    {"self_few", SELF2 "out(x,z) :- c(x,y), c(y,z).\n", "c", 2, 8, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_wide", SELF3 "out(x,z) :- c(x,y,w), c(y,z,v).\n", "c", 3, 20,
     "VJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_projected", ".decl c(x:int64,y:int64,w:int64)\n"
     ".decl out(z:int64)\nout(z) :- c(x,y,w), c(y,z,v).\n", "c", 3, 20,
     "VJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_same_key", SELF2 "out(y,z) :- c(x,y), c(x,z).\n", "c", 2, 20,
     "VJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    /* A constant and an arithmetic head column: the MAP after the JOIN. */
    {"self_const_head", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,k:int64)\nout(x,5) :- c(x,y), c(y,z).\n", "c", 2,
     20, "VJMC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_arith_head", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,k:int64)\nout(x,z+1) :- c(x,y), c(y,z).\n", "c",
     2, 20, "VJMC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    /* Two keys over skewed rows, on which the second key rejects rows. */
    {"self_composite", SELF3 "out(x,z) :- c(x,y,w), c(y,w,z).\n", "c", 3,
     20, "VJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1,
     .self_skew = true},
    /* Cold row 2, (1, 4, 7), and row 8 pass the FILTER. */
    {"self_filter", SELF3 "out(x,z) :- c(x,y,w), w = 7, c(y,z,v).\n", "c", 3,
     20, "VFJFMC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_filter_few", SELF3 "out(x,z) :- c(x,y,w), w = 7, c(y,z,v).\n",
     "c", 3, 9, "VFJFMC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_filter_twice", SELF3
     "out(x,z) :- c(x,y,w), w = 7, c(y,u,v), c(u,z,t).\n", "c", 3, 20,
     "VFJJFMC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 2},
    {"self_filter_between", SELF_A3
     "out(x,z) :- c(x,y,w), w = 7, a(y,u), c(u,z,v).\n", "c", 3, 20,
     "VFJJFMC", 0, "out", NULL, "a", 2, 20, 0, false, .self = 1},
    {"self_filter_then_resident", SELF_A3
     "out(x,z) :- c(x,y,w), w = 7, c(y,u,v), a(u,z).\n", "c", 3, 20,
     "VFJJFMC", 0, "out", NULL, "a", 2, 20, 0, false, .self = 1},
    {"self_twice", SELF2 "out(x,z) :- c(x,y), c(y,u), c(u,z).\n", "c", 2, 20,
     "VJJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 2},
    /* A JOIN of a resident input before the one that reads the copy, after
     * it, and with two keys before it. */
    {"self_between", SELF_A "out(x,u) :- c(x,y), a(y,z), c(z,u).\n", "c", 2,
     20, "VJJC", 0, "out", NULL, "a", 2, 20, 0, false, .self = 1},
    {"self_then_resident", SELF_A "out(x,u) :- c(x,y), c(y,z), a(z,u).\n",
     "c", 2, 20, "VJJC", 0, "out", NULL, "a", 2, 20, 0, false, .self = 1},
    {"self_resident_keys", ".decl c(x:int64,y:int64)\n"
     ".decl a(y:int64,u:int64,w:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- c(x,y), a(y,u,w), c(u,w).\n", "c", 2, 20, "VJJC", 0,
     "out", NULL, "a", 3, 20, 0, false, .self = 1},
    /* From program facts, the copy read twice, the last JOIN with two
     * keys; and, from an edited plan, a permuting MAP over the first
     * input, which the copy's columns do not follow. */
    {"self_triangle", SELF_FACTS "out(x,y,z) :- c(x,y), c(y,z), c(z,x).\n",
     "c", 0, 0, "VJJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 2},
    {"self_mapped", SELF_FACTS "out(x,y,z) :- c(x,y), c(y,z).\n", "c", 0, 0,
     "VMJC", 3, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_string", ".decl c(s:symbol,t:symbol)\n"
     ".decl out(s:symbol,u:symbol)\n"
     "c(\"p\",\"q\"). c(\"q\",\"r\"). c(\"r\",\"p\").\n"
     "out(s,u) :- c(s,t), c(t,u).\n", "c", 0, 0, "VJC", 0, "out", NULL,
     NULL, 0, 0, 0, false, .self = 1},
    /* A COUNT, MIN or MAX after the JOIN, and a COUNT after a FILTER. */
    {"self_count", SELF_COUNT "out(x,count(z)) :- c(x,y), c(y,z).\n", "c", 2,
     20, "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_count_few", SELF_COUNT "out(x,count(z)) :- c(x,y), c(y,z).\n",
     "c", 2, 8, "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_min", SELF_COUNT "out(x,min(z)) :- c(x,y), c(y,z).\n", "c", 2, 20,
     "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_max", SELF_COUNT "out(x,max(z)) :- c(x,y), c(y,z).\n", "c", 2, 20,
     "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_filter_count", ".decl c(x:int64,y:int64,w:int64)\n"
     ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- c(x,y,w), w = 7, c(y,z,v).\n", "c", 3, 20,
     "VFJFRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    /* Over cold rows (i % 4, i), a row (x, x) of the first input, x < 4,
     * joins every row i with i % 4 == x. */
    {"self_fan", SELF2 "out(x,z) :- c(x,y), c(y,z).\n", "c", 2, 12, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1, .self_fan = 4},
    {"self_fan_same_key", SELF2 "out(y,z) :- c(x,y), c(x,z).\n", "c", 2, 12,
     "VJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1,
     .self_fan = 4},
    {"self_fan_count", SELF_COUNT "out(x,count(z)) :- c(x,y), c(y,z).\n",
     "c", 2, 12, "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1,
     .self_fan = 4},
    {"self_fan_min", SELF_COUNT "out(x,min(z)) :- c(x,y), c(y,z).\n", "c", 2,
     12, "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1,
     .self_fan = 4},
    {"self_fan_max", SELF_COUNT "out(x,max(z)) :- c(x,y), c(y,z).\n", "c", 2,
     12, "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1,
     .self_fan = 4},
    /* Empty inputs, loaded. */
    {"self_empty", SELF2 "out(x,z) :- c(x,y), c(y,z).\n", "c", 2, 0, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1},
    {"self_twice_empty", SELF2 "out(x,z) :- c(x,y), c(y,u), c(u,z).\n", "c",
     2, 0, "VJJC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 2},
    /* Both: the rule's first input a and the input c of its first JOIN
     * are both cold. */
#define BOTH2 ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
#define BOTH_AGG BOTH2 ".decl out(x:int64,n:int64)\n"
#define BOTH_KEYS ".decl a(x:int64,y:int64)\n" \
        ".decl c(x:int64,y:int64,z:int64)\n"
#define BOTH_PREFIX ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(y:int64,z:int64)\n"
    {"both", BOTH2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    {"both_few", BOTH2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 6, "VJC", 0, "out", NULL,
     "a", 2, 8, 0, true, .both = true},
    {"both_project", BOTH2 ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    {"both_wide", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,p:int64,q:int64,z:int64)\n"
     ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(y,p,q,z).\n", "c", 4, 10, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    /* A constant and an arithmetic head column: the MAP after the JOIN. */
    {"both_const_head", BOTH2 ".decl out(x:int64,k:int64)\n"
     "out(x,5) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJMC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    {"both_arith_head", BOTH2 ".decl out(x:int64,k:int64)\n"
     "out(x,z+1) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJMC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    /* Two keys over skewed rows of a, on which the second key rejects
     * rows. */
    {"both_composite", BOTH_KEYS ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), c(x,y,z).\n", "c", 3, 20, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .skew = true, .both = true},
    /* Rows of a with w = 7 pass the FILTER, among them row 2,
     * (1, 4, 7). */
    {"both_filter", BOTH_PREFIX ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 20, "VFJFMC", 0,
     "out", NULL, "a", 3, 20, 0, true, .both = true},
    /* Row 2 of a, (1, 4, 7), passes the FILTER and joins cold row 8,
     * (4, 7). */
    {"both_filter_few", BOTH_PREFIX ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 9, "VFJFMC", 0,
     "out", NULL, "a", 3, 16, 0, true, .both = true},
    {"both_filter_twice", BOTH_PREFIX ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), w = 7, c(y,z), c(z,u).\n", "c", 2, 20,
     "VFJJFMC", 0, "out", NULL, "a", 3, 20, 0, true, .twice = true,
     .both = true},
    /* The copy of c read again by later JOINs. */
    {"both_twice", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, 20, "VJJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .twice = true, .both = true},
    {"both_twice_few", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, 8, "VJJC", 0, "out",
     NULL, "a", 2, 13, 0, true, .twice = true, .both = true},
    {"both_thrice", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), c(z,w), c(w,u).\n", "c", 2, 20, "VJJJC",
     0, "out", NULL, "a", 2, 20, 0, true, .twice = true, .both = true},
    /* A COUNT, MIN or MAX after the JOIN, a COUNT after a FILTER, and a
     * COUNT over cold rows that repeat every 13 rows, three times. */
    {"both_count", BOTH_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n", "c", 2,
     20, "VJRC", 0, "out", NULL, "a", 2, 20, 0, true, .both = true},
    {"both_count_few", BOTH_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n", "c",
     2, 6, "VJRC", 0, "out", NULL, "a", 2, 13, 0, true, .both = true},
    {"both_min", BOTH_AGG "out(x,min(z)) :- a(x,y), c(y,z).\n", "c", 2, 20,
     "VJRC", 0, "out", NULL, "a", 2, 20, 0, true, .both = true},
    {"both_max", BOTH_AGG "out(x,max(z)) :- a(x,y), c(y,z).\n", "c", 2, 20,
     "VJRC", 0, "out", NULL, "a", 2, 20, 0, true, .both = true},
    {"both_filter_count", BOTH_PREFIX ".decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- a(x,y,w), w = 7, c(y,z).\n", "c", 2, 20, "VFJFRC",
     0, "out", NULL, "a", 3, 20, 0, true, .both = true},
    {"both_fanout", BOTH_AGG "out(x,count(z)) :- a(x,y), c(y,z).\n", "c", 2,
     39, "VJRC", 0, "out", NULL, "a", 2, 20, 0, true, 3, .both = true},
    /* From program facts, STRING keys; and, from an edited plan, a
     * permuting MAP over a before the JOIN. */
    {"both_string", ".decl a(x:int64,s:symbol)\n"
     ".decl c(s:symbol,z:int64)\n.decl out(x:int64,z:int64)\n"
     "a(1,\"a\"). a(2,\"b\"). a(3,\"a\"). a(4,\"d\").\n"
     "c(\"a\",10). c(\"b\",20). c(\"a\",30).\n"
     "out(x,z) :- a(x,s), c(s,z).\n", "c", 0, 0, "VJC", 0, "out", NULL,
     "a", 0, 0, 0, true, .both = true},
    {"both_mapped", BOTH2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VMJC", 3, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    /* Empty inputs, loaded. */
    {"both_left_empty", BOTH2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 20, "VJC", 0, "out", NULL,
     "a", 2, 0, 0, true, .both = true},
    {"both_right_empty", BOTH2 ".decl out(x:int64,y:int64,z:int64)\n"
     "out(x,y,z) :- a(x,y), c(y,z).\n", "c", 2, 0, "VJC", 0, "out", NULL,
     "a", 2, 20, 0, true, .both = true},
    {"both_empty", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, 0, "VJJC", 0, "out",
     NULL, "a", 2, 0, 0, true, .twice = true, .both = true},
    /* The first input read again beside the other: after a JOIN of c, a
     * JOIN of a; a JOIN of a with itself, then a JOIN of c; and JOINs of
     * c, a and c in turn, which scan the copy of c twice. */
    {"both_other_then_self", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), a(z,u).\n", "c", 2, 20, "VJJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .both = true, .copies = 2},
    {"both_other_then_self_few", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), a(z,u).\n", "c", 2, 8, "VJJC", 0, "out",
     NULL, "a", 2, 13, 0, true, .both = true, .copies = 2},
    {"both_self_then_other", BOTH2 ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), a(y,z), c(z,u).\n", "c", 2, 20, "VJJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .both = true, .copies = 2},
    {"both_alternate", BOTH2 ".decl out(x:int64,w:int64)\n"
     "out(x,w) :- a(x,y), c(y,z), a(z,u), c(u,w).\n", "c", 2, 20, "VJJJC",
     0, "out", NULL, "a", 2, 20, 0, true, .twice = true, .both = true,
     .copies = 3},
    {"both_alternate_few", BOTH2 ".decl out(x:int64,w:int64)\n"
     "out(x,w) :- a(x,y), c(y,z), a(z,u), c(u,w).\n", "c", 2, 8, "VJJJC",
     0, "out", NULL, "a", 2, 13, 0, true, .twice = true, .both = true,
     .copies = 3},
    /* A cold input with an INLINE compound column `pair/2`, three physical
     * lanes with the int64 before it, read by a JOIN: as the rule's first
     * input, with a FILTER on a lane before the JOIN, as a right input, on
     * two keys over both lanes, by a self-JOIN, and with two cold inputs,
     * either or both of them INLINE, one read again beside the other. */
    {"inline_join", INLINE_JOIN "out(i,z) :- c(i,pair(x,y)), r(x,z).\n",
     "c", 3, 20, "VJC", 0, "out", NULL, "r", 2, 20, .inl = true},
    {"inline_join_few", INLINE_JOIN "out(i,z) :- c(i,pair(x,y)), r(x,z).\n",
     "c", 3, 6, "VJC", 0, "out", NULL, "r", 2, 13, .inl = true},
    {"inline_join_count", INLINE_JOIN
     "out(i,count(z)) :- c(i,pair(x,y)), r(x,z).\n", "c", 3, 20, "VJRC", 0,
     "out", NULL, "r", 2, 20, .inl = true},
    {"inline_join_count_few", INLINE_JOIN
     "out(i,count(z)) :- c(i,pair(x,y)), r(x,z).\n", "c", 3, 6, "VJRC", 0,
     "out", NULL, "r", 2, 13, .inl = true},
    {"inline_join_min", INLINE_JOIN
     "out(i,min(z)) :- c(i,pair(x,y)), r(x,z).\n", "c", 3, 20, "VJRC", 0,
     "out", NULL, "r", 2, 20, .inl = true},
    {"inline_filter_join", INLINE_JOIN
     "out(i,z) :- c(i,pair(1,y)), r(y,z).\n", "c", 3, 30, "VFJC", 0, "out",
     NULL, "r", 2, 20, .inl = true},
    {"inline_filter_join_few", INLINE_JOIN
     "out(i,z) :- c(i,pair(1,y)), r(y,z).\n", "c", 3, 10, "VFJC", 0, "out",
     NULL, "r", 2, 13, .inl = true},
    {"right_inline", RIGHT_INLINE ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,pair(u,v)).\n", "c", 3, 20, "VJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .inl = true},
    {"right_inline_few", RIGHT_INLINE ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,pair(u,v)).\n", "c", 3, 6, "VJC", 0, "out",
     NULL, "a", 2, 13, 0, true, .inl = true},
    {"right_inline_count", RIGHT_INLINE ".decl out(x:int64,n:int64)\n"
     "out(x,count(u)) :- a(x,y), c(y,pair(u,v)).\n", "c", 3, 20, "VJRC", 0,
     "out", NULL, "a", 2, 20, 0, true, .inl = true},
    {"right_inline_composite", ".decl a(x:int64,u:int64,v:int64)\n"
     ".decl c(y:int64,p:pair/2 inline)\n.decl out(x:int64,y:int64)\n"
     "out(x,y) :- a(x,u,v), c(y,pair(u,v)).\n", "c", 3, 20, "VJC", 0, "out",
     NULL, "a", 3, 20, 0, true, .inl = true},
    {"self_inline", SELF_INLINE ".decl out(i:int64,j:int64)\n"
     "out(i,j) :- c(i,pair(x,y)), c(x,pair(j,k)).\n", "c", 3, 20, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1, .inl = true},
    {"self_inline_few", SELF_INLINE ".decl out(i:int64,j:int64)\n"
     "out(i,j) :- c(i,pair(x,y)), c(x,pair(j,k)).\n", "c", 3, 8, "VJC", 0,
     "out", NULL, NULL, 0, 0, 0, false, .self = 1, .inl = true},
    {"self_inline_count", SELF_INLINE ".decl out(i:int64,n:int64)\n"
     "out(i,count(j)) :- c(i,pair(x,y)), c(x,pair(j,k)).\n", "c", 3, 20,
     "VJRC", 0, "out", NULL, NULL, 0, 0, 0, false, .self = 1, .inl = true},
    {"both_inline_right", RIGHT_INLINE ".decl out(x:int64,j:int64)\n"
     "out(x,j) :- a(x,y), c(y,pair(j,k)).\n", "c", 3, 20, "VJC", 0, "out",
     NULL, "a", 2, 20, 0, true, .both = true, .inl = true},
    {"both_inline_right_few", RIGHT_INLINE ".decl out(x:int64,j:int64)\n"
     "out(x,j) :- a(x,y), c(y,pair(j,k)).\n", "c", 3, 6, "VJC", 0, "out",
     NULL, "a", 2, 8, 0, true, .both = true, .inl = true},
    {"both_inline_left", ".decl a(i:int64,p:pair/2 inline)\n"
     ".decl c(x:int64,z:int64)\n.decl out(i:int64,z:int64)\n"
     "out(i,z) :- a(i,pair(x,y)), c(x,z).\n", "c", 2, 20, "VJC", 0, "out",
     NULL, "a", 3, 20, 0, true, .both = true, .inl = true},
    {"both_inline_both", ".decl a(i:int64,p:pair/2 inline)\n"
     ".decl c(x:int64,q:pair/2 inline)\n.decl out(i:int64,u:int64)\n"
     "out(i,u) :- a(i,pair(x,y)), c(x,pair(u,v)).\n", "c", 3, 20, "VJC", 0,
     "out", NULL, "a", 3, 20, 0, true, .both = true, .inl = true},
    {"both_inline_both_few", ".decl a(i:int64,p:pair/2 inline)\n"
     ".decl c(x:int64,q:pair/2 inline)\n.decl out(i:int64,u:int64)\n"
     "out(i,u) :- a(i,pair(x,y)), c(x,pair(u,v)).\n", "c", 3, 6, "VJC", 0,
     "out", NULL, "a", 3, 8, 0, true, .both = true, .inl = true},
    {"rebind_inline", RIGHT_INLINE ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,pair(z,w)), a(z,u).\n", "c", 3, 20, "VJJC", 0,
     "out", NULL, "a", 2, 20, 0, true, .both = true, .copies = 2,
     .inl = true},
    {"rebind_inline_few", RIGHT_INLINE ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,pair(z,w)), a(z,u).\n", "c", 3, 8, "VJJC", 0,
     "out", NULL, "a", 2, 13, 0, true, .both = true, .copies = 2,
     .inl = true},
};

#define NQCASES (sizeof(qcases) / sizeof(qcases[0]))

static const qcase_t *
find_qcase(const char *name)
{
    for (size_t i = 0; i < NQCASES; i++)
        if (!strcmp(qcases[i].name, name)) return &qcases[i];
    CHECK(false);
    return NULL;
}

static const char *
case_text(const qcase_t *c)
{
    plan_edit = c->edit;
    return c->text ? c->text
           : wide_program(strcmp(c->name, "wide") ? 2 : 1);
}

/* The cold rule's op order: VARIABLE, MAP, FILTER, CONSOLIDATE, REDUCE and
 * JOIN as VMFCRJ, anything else as '?'. */
static void
ops_of(const fixture_t *f, char got[16])
{
    const wl_plan_relation_t *rp = &f->plan->strata[0].relations[0];
    memset(got, 0, 16);
    for (uint32_t i = 0; i < rp->op_count && i < 15; i++) {
        switch (rp->ops[i].op) {
        case WL_PLAN_OP_VARIABLE: got[i] = 'V'; break;
        case WL_PLAN_OP_MAP: got[i] = 'M'; break;
        case WL_PLAN_OP_FILTER: got[i] = 'F'; break;
        case WL_PLAN_OP_CONSOLIDATE: got[i] = 'C'; break;
        case WL_PLAN_OP_REDUCE: got[i] = 'R'; break;
        case WL_PLAN_OP_JOIN: got[i] = 'J'; break;
        default: got[i] = '?'; break;
        }
    }
}

/* The cold rule's op order, as asserted by each case. */
static void
expect_ops(const fixture_t *f, const qcase_t *c)
{
    char got[16];
    ops_of(f, got);
    if (strcmp(got, c->ops))
        fprintf(stderr, "%s: ops %s, want %s\n", where, got, c->ops);
    CHECK(!strcmp(got, c->ops));
}

static char where_buf[128];

static void
set_where(const qcase_t *c, via_t via, const char *what)
{
    snprintf(where_buf, sizeof(where_buf), "%s/%s%s%s/%s", c->name,
        via == VIA_SEAL ? "seal" : "load",
        !c->both ? "" : both_left_first ? "/left_first" : "/right_first",
        !c->both ? "" : both_left_via == VIA_SEAL ? "_sealed" : "_loaded",
        what);
    where = where_buf;
}

/* The resolution prepayment, from the plan, with u = end + 1: each prefix
 * op costs u plus, for a MAP, u and its expression bytes per lane; before a
 * REDUCE every prefix op is counted twice, and the REDUCE costs u, u per
 * group key, u for the operand, and its expression bytes. */
static uint64_t
expected_decode_work(const fixture_t *f, const qcase_t *c)
{
    /* A right input is read whole: its scan decodes no prefix. In a both
     * case the rule's first input is scanned through its prefix. */
    if (c->cold_right && !c->both) return 0;
    const wl_plan_relation_t *rp = &f->plan->strata[0].relations[0];
    uint32_t end = 1;
    while (end < rp->op_count && (rp->ops[end].op == WL_PLAN_OP_MAP ||
        rp->ops[end].op == WL_PLAN_OP_FILTER)) end++;
    bool reduce = rp->ops[end].op == WL_PLAN_OP_REDUCE;
    uint64_t unit = 1u + end, total = 0;
    for (uint32_t i = 1; i <= end; i++) {
        const wl_plan_op_t *op = &rp->ops[i];
        if (i == end && !reduce) break;
        uint64_t cost = unit;
        if (op->op == WL_PLAN_OP_MAP) {
            for (uint32_t l = 0; l < op->project_count; l++)
                cost += unit + (l < op->map_expr_count ?
                    op->map_exprs[l].size : 0u);
        } else if (op->op == WL_PLAN_OP_REDUCE) {
            cost += unit * (op->group_by_count + 1u) + op->agg_expr.size;
        }
        total += i == end ? cost : reduce ? 2u * cost : cost;
    }
    return total;
}

/* Seal the program facts of a case without generated rows, or fill and
 * seal or load its inputs. */
static void
inputs(fixture_t *f, const qcase_t *c, via_t via)
{
    if (c->width) {
        prepare(f, c, via);
        return;
    }
    if (c->both && both_left_first)
        cold_input(f, c->right, 0, 0, 0, false, VIA_SEAL);
    cold_input(f, c->cold, 0, 0, 0, false, VIA_SEAL);
    if (c->both && !both_left_first)
        cold_input(f, c->right, 0, 0, 0, false, VIA_SEAL);
}

/* A controlled SNAPSHOT before any STEP evaluates over the cold inputs: it
 * passes the cold scans, moves no raw cold counter and delivers what the
 * uncontrolled SNAPSHOT delivers, and the STEP after it completes without an
 * attempt. */
static void
snapshot_first(const qcase_t *c, via_t via)
{
    set_where(c, via, "snapshot_first");
    fixture_t f;
    fixture(&f, case_text(c));
    inputs(&f, c, via);
    uint64_t scans = wl_columnar_ops_test_raw_cold_scans;
    uint64_t aggregates = wl_columnar_ops_test_raw_cold_aggregates;
    uint64_t joins = wl_columnar_join_test_raw_cold_joins;
    uint64_t rights = wl_columnar_join_test_raw_cold_right_joins;
    uint64_t join_aggregates = wl_columnar_join_test_raw_cold_join_aggregates;
    capture_t a = {0, 0}, b = {0, 0};
    hooks_clear();
    int rc = wl_session_snapshot(f.s, capture_tuple, &a);
    CHECK(wl_columnar_ops_test_raw_cold_scans == scans &&
        wl_columnar_ops_test_raw_cold_aggregates == aggregates &&
        wl_columnar_join_test_raw_cold_joins == joins &&
        wl_columnar_join_test_raw_cold_right_joins == rights &&
        wl_columnar_join_test_raw_cold_join_aggregates == join_aggregates);
    CHECK(!rc && checkpoints > 0);
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b));
    if (a.rows != b.rows || a.hash != b.hash)
        fprintf(stderr, "%s: snapshot rows %llu, uncontrolled %llu\n",
            where, (unsigned long long)a.rows, (unsigned long long)b.rows);
    CHECK(a.rows == b.rows && a.hash == b.hash);
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(!checkpoints && !join_checkpoints && !reduce_checkpoints);
    CHECK(!until_done(f.raw));
    expect_heads(&f, c);
    snapshot_check(&f);
    fixture_destroy(&f);
}

/* Admitted case: a first and a second STEP, both sessions equal. */
static void
run_qcase(const qcase_t *c, via_t via)
{
    if (!c->width && via == VIA_LOAD) return; /* Facts load resident. */
    if (!c->rows && c->width && via == VIA_SEAL) return; /* Seal needs rows. */
    set_where(c, via, "run");
    fixture_t f;
    fixture(&f, case_text(c));
    expect_ops(&f, c);
    /* The planner's orientation: the cold input is the JOIN's right input
     * exactly in the cases that say so. In the second cases that JOIN
     * follows JOINs of the resident input with itself. */
    const wl_plan_relation_t *rp = &f.plan->strata[0].relations[0];
    uint32_t join = 0;
    while (join < rp->op_count && rp->ops[join].op != WL_PLAN_OP_JOIN) join++;
    for (; c->second && join < rp->op_count &&
        (rp->ops[join].op != WL_PLAN_OP_JOIN ||
        strcmp(rp->ops[join].right_relation, c->cold)); join++)
        CHECK(rp->ops[join].op != WL_PLAN_OP_JOIN ||
            !strcmp(rp->ops[join].right_relation, rp->ops[0].relation_name));
    CHECK(!c->second || join < rp->op_count);
    /* Exactly the right filter cases carry a right filter, on a JOIN of the
     * resident input with itself. */
    bool right_filter = false;
    for (uint32_t i = 0; i < rp->op_count; i++)
        right_filter |= rp->ops[i].op == WL_PLAN_OP_JOIN &&
            rp->ops[i].right_filter_expr.size &&
            !strcmp(rp->ops[i].right_relation, rp->ops[0].relation_name);
    CHECK(right_filter == (!strncmp(c->name, "right_second_filter", 19) ||
        !strcmp(c->name, "right_second_all_filtered")));
    /* Exactly the twice cases read the cold input at two JOINs or more. In
     * the self cases the rule's first input is the cold input, which `self`
     * JOINs read again, `first_cold` the first of them and `later_cold`
     * those after the rule's first JOIN. */
    uint32_t cold_joins = 0, joins = 0, first_cold = rp->op_count;
    uint32_t later_cold = 0;
    for (uint32_t i = 0; i < rp->op_count; i++) {
        bool cold_join = rp->ops[i].op == WL_PLAN_OP_JOIN &&
            !strcmp(rp->ops[i].right_relation, c->cold);
        joins += rp->ops[i].op == WL_PLAN_OP_JOIN;
        cold_joins += cold_join;
        later_cold += (cold_join || (c->copies &&
            rp->ops[i].op == WL_PLAN_OP_JOIN)) && i > join;
        if (cold_join && first_cold == rp->op_count) first_cold = i;
    }
    /* In the cases that read both inputs in turns, every JOIN reads one of
     * them, and the input read changes copies - 1 times. */
    uint32_t turns = 0;
    const char *read = NULL;
    for (uint32_t i = 0; c->copies && i < rp->op_count; i++) {
        if (rp->ops[i].op != WL_PLAN_OP_JOIN) continue;
        CHECK(!strcmp(rp->ops[i].right_relation, c->cold) ||
            !strcmp(rp->ops[i].right_relation, c->right));
        turns += !read || strcmp(read, rp->ops[i].right_relation) != 0;
        read = rp->ops[i].right_relation;
    }
    CHECK(turns == c->copies);
    CHECK(c->self ? !strcmp(rp->ops[0].relation_name, c->cold) &&
        cold_joins == c->self && !c->cold_right && !c->twice &&
        !c->second : c->copies || join == rp->op_count ||
        (c->cold_right == !strcmp(rp->ops[join].right_relation, c->cold) &&
        c->cold_right == !!strcmp(rp->ops[0].relation_name, c->cold)));
    CHECK(c->self || (cold_joins > 1) == c->twice);
    CHECK(strcmp(c->name, "self_triangle") || rp->ops[2].key_count == 2);
    CHECK(strcmp(c->name, "self_resident_keys") ||
        (rp->ops[1].key_count == 1 && rp->ops[2].key_count == 2));
    /* The JOIN that reads the cold input has two keys exactly in the
     * composite cases, and the permuted ones pair each left key with a
     * right column of another position. */
    bool composite = strstr(c->name, "composite") != NULL;
    CHECK(join == rp->op_count ||
        (rp->ops[join].key_count == 2) == composite);
    for (uint32_t k = 0; strstr(c->name, "permuted") && k < 2; k++)
        CHECK(strcmp(rp->ops[join].left_keys[k],
            rp->ops[join].right_keys[k]) != 0);
    /* A later case's last JOIN comes after that one and has two keys; its
     * generated rows are skewed so that the second key discriminates. */
    uint32_t last = rp->op_count;
    while (last && rp->ops[last - 1].op != WL_PLAN_OP_JOIN) last--;
    CHECK(!c->later || (last > join + 1 && rp->ops[last - 1].key_count == 2 &&
        (c->skew || !c->width)));
    inputs(&f, c, via);
    bool join_reduce = strchr(c->ops, 'J') && strchr(c->ops, 'R');
    uint64_t raw_joins = wl_columnar_join_test_raw_cold_joins;
    uint64_t raw_scans = wl_columnar_ops_test_raw_cold_scans;
    uint64_t raw_join_aggregates =
        wl_columnar_join_test_raw_cold_join_aggregates;
    uint64_t raw_right_joins = wl_columnar_join_test_raw_cold_right_joins;
    CHECK(!until_done(f.raw));
    /* The uncontrolled oracle reads the cold input before its JOIN through
     * the raw cold-left JOIN, or after a prefix through the raw scan, as a
     * right input through the raw JOIN of a cold right input, and an
     * aggregate after the JOIN through the raw cold JOIN aggregate. */
    CHECK(!strchr(c->ops, 'J') || (c->cold_right && !c->both) ||
        wl_columnar_join_test_raw_cold_joins +
        wl_columnar_ops_test_raw_cold_scans > raw_joins + raw_scans);
    /* In the self and both cases the raw JOIN of a cold right input reads
     * the input after a prefix, which the raw scan reads, and at a JOIN
     * after the rule's first, the raw cold-left JOIN running the first JOIN
     * after no prefix and the raw cold JOIN aggregate a JOIN before a
     * REDUCE. */
    bool raw_right = PAIRED(c) ? !join_reduce &&
        (c->ops[1] != 'J' || later_cold > 0) : c->cold_right && !join_reduce;
    CHECK(raw_right ==
        (wl_columnar_join_test_raw_cold_right_joins > raw_right_joins));
    CHECK(!join_reduce || wl_columnar_join_test_raw_cold_join_aggregates >
        raw_join_aggregates);
    for (int round = 0; round < 2; round++) {
        uint64_t raw = wl_columnar_ops_test_raw_cold_scans;
        uint64_t raw_aggregates = wl_columnar_ops_test_raw_cold_aggregates;
        raw_joins = wl_columnar_join_test_raw_cold_joins;
        raw_join_aggregates = wl_columnar_join_test_raw_cold_join_aggregates;
        raw_right_joins = wl_columnar_join_test_raw_cold_right_joins;
        hooks_clear();
        CHECK(!until_done(f.s));
        CHECK(round || checkpoints > 0);
        bool copied = c->cold_right || c->self;
        CHECK(round || right_scan_seen == copied);
        /* The copy is scanned at the JOIN that reads it, which then runs; in
         * the self cases after the scan of the first input and after any
         * JOIN of a resident input before that JOIN. */
        CHECK(round || (joins_before_right > 0) ==
            (c->self ? first_cold > join : c->second));
        CHECK(round || !PAIRED(c) || (checkpoints_before_right > 0 &&
            checkpoints_before_right < checkpoints));
        CHECK(round || !copied || join_checkpoints > joins_before_right);
        /* The input is scanned once as a right input, and every JOIN of
         * the rule runs; in the twice, self and both cases the JOINs that
         * read the input read the same copy. A case that reads two inputs
         * in turns scans a copy at each change. */
        if (!round && copied && right_scans != (c->copies ? c->copies : 1))
            fprintf(stderr, "%s: right scans %llu\n", where,
                (unsigned long long)right_scans);
        CHECK(round || !copied || right_scans == (c->copies ? c->copies : 1));
        CHECK(round || !(c->twice || PAIRED(c)) || join_starts == joins);
        CHECK(wl_columnar_join_test_raw_cold_right_joins == raw_right_joins);
        CHECK(round || !strchr(c->ops, 'R') || reduce_checkpoints > 0);
        CHECK(round || !strchr(c->ops, 'J') || join_checkpoints > 0);
        /* A JOIN case with right rows, cold rows and no all-rejecting
         * FILTER yields. */
        CHECK(!strchr(c->ops, 'J') || !c->right_rows ||
            (c->width && !c->rows) ||
            strstr(c->name, "all_filtered") || head_rows(f.s, c->head) > 0);
        /* Program facts give no generated rows to check: the STRING right
         * filter case keeps (1, 20) and (2, 30) and drops (1, 10), and the
         * STRING twice case gives (1, "r") and (2, "p"). */
        CHECK((strcmp(c->name, "right_second_filter_string") &&
            strcmp(c->name, "right_twice_string")) ||
            head_rows(f.s, c->head) == 2);
        /* A self case publishes rows unless its input is empty. From the
         * facts, the triangle gives the six rotations of (1, 2, 3) and
         * (1, 2, 4), not (4, 3, 1), whose (1, 4) is no row; the mapped
         * case the eight paths of two rows; and the STRING case p to r, q
         * to p and r to q. */
        CHECK(!c->self || (c->width && !c->rows) ||
            head_rows(f.s, c->head) > 0);
        CHECK(strcmp(c->name, "self_triangle") ||
            head_rows(f.s, c->head) == 6);
        CHECK(strcmp(c->name, "self_mapped") ||
            head_rows(f.s, c->head) == 8);
        CHECK(strcmp(c->name, "self_string") ||
            head_rows(f.s, c->head) == 3);
        /* A both case publishes rows unless an input is empty; from the
         * facts, the STRING case pairs 1 and 3 with 10 and 30, and 2 with
         * 20. */
        CHECK(!c->both || (c->width && (!c->rows || !c->right_rows)) ||
            head_rows(f.s, c->head) > 0);
        CHECK(strcmp(c->name, "both_string") ||
            head_rows(f.s, c->head) == 5);
        /* Each left row joins right_rows / right_fan right rows; inserted
         * duplicates stay, and the COUNT counts every pair. */
        const col_rel_t *out = session_find_rel((wl_col_session_t *)f.s,
                c->head);
        for (uint32_t i = 0; c->right_fan && out && i < out->nrows; i++) {
            int64_t left = 0;
            for (uint32_t k = 0; k < c->rows; k++)
                left += cell(k, 0) == col_rel_get(out, i, 0);
            CHECK(col_rel_get(out, i, 1) ==
                left * (int64_t)(c->right_rows / c->right_fan));
        }
        CHECK(!c->right_fan || (out && out->nrows > 0));
        /* Each left row's key matches cold_fan cold rows, which repeat
         * every 13 rows; the COUNT counts every pair. */
        for (uint32_t i = 0; c->cold_fan && out && i < out->nrows; i++) {
            int64_t left = 0;
            for (uint32_t k = 0; k < c->right_rows; k++)
                left += cell(k, 0) == col_rel_get(out, i, 0);
            CHECK(col_rel_get(out, i, 1) == left * (int64_t)c->cold_fan);
        }
        CHECK(!c->cold_fan || (out && out->nrows > 0));
        /* With self_fan a row x of the first input joins several rows of
         * the copy: two head rows share their first column, or, after a
         * REDUCE, a COUNT exceeds one or a MAX is not x, the least of
         * them; a MIN is x, which only the comparison with the resident
         * sessions checks. */
        bool fanned = false;
        for (uint32_t i = 0; c->self_fan && out && i < out->nrows; i++)
            for (uint32_t k = 0; !join_reduce && k < i; k++)
                fanned |= col_rel_get(out, i, 0) == col_rel_get(out, k, 0);
        for (uint32_t i = 0; c->self_fan && join_reduce && out &&
            i < out->nrows; i++)
            fanned |= strstr(c->name, "count") ? col_rel_get(out, i, 1) > 1
                : strstr(c->name, "max") ?
                col_rel_get(out, i, 1) != col_rel_get(out, i, 0) : true;
        CHECK(!c->self_fan || fanned);
        /* With skew only the even rows of `right` match on both keys, and
         * the odd ones bring first columns the even ones lack, so every
         * head row's first column is that of an even row. */
        for (uint32_t i = 0; c->skew && !c->later && out && i < out->nrows;
            i++) {
            bool even = false;
            for (uint32_t k = 0; k < c->right_rows; k += 2)
                even |= cell(k, 0) == col_rel_get(out, i, 0);
            CHECK(even);
        }
        CHECK(!c->skew || !c->right_rows || (out && out->nrows > 0));
        /* After a later JOIN with two keys every head row holds an even
         * index of `right` (1), or two equal values that a JOIN on one of
         * the keys alone would pair with other ones (2). */
        for (uint32_t i = 0; c->later && out && i < out->nrows; i++)
            CHECK(c->later == 1 ? col_rel_get(out, i, 1) % 2 == 0 :
                col_rel_get(out, i, 0) == col_rel_get(out, i, 1));
        CHECK(!c->later || c->width || (out && out->nrows > 0));
        /* An aggregate over an empty right input yields no row. */
        CHECK(!join_reduce || !c->right || c->right_rows ||
            head_rows(f.s, c->head) == 0);
        CHECK(wl_columnar_join_test_raw_cold_joins == raw_joins);
        CHECK(wl_columnar_join_test_raw_cold_join_aggregates ==
            raw_join_aggregates);
        /* The scan of the first input prepays its prefix's resolution;
         * the scan of a right input, which reads it whole, none. */
        uint64_t decoded = c->cold_right && !c->both ? right_decode_work :
            decode_work;
        if (!round && decoded != expected_decode_work(&f, c))
            fprintf(stderr, "%s: decode work %llu, want %llu\n", where,
                (unsigned long long)decoded,
                (unsigned long long)expected_decode_work(&f, c));
        CHECK(round || decoded == expected_decode_work(&f, c));
        CHECK(round || !PAIRED(c) || !right_decode_work);
        CHECK(wl_columnar_ops_test_raw_cold_scans == raw);
        CHECK(wl_columnar_ops_test_raw_cold_aggregates == raw_aggregates);
        if (round) CHECK(!until_done(f.raw));
        expect_heads(&f, c);
        snapshot_check(&f);
    }
    if (c->edit || join_reduce || PAIRED(c) ||
        ((c->cold_right || composite || c->later) && c->width)) {
        /* The plan over a resident input, uncontrolled; after a JOIN and
         * an aggregate, for a cold right input and for a JOIN with two
         * keys, also controlled, which reaches the same JOIN and REDUCE
         * attempts without the cold scan. */
        fixture_t g;
        fixture(&g, case_text(c));
        if (c->right)
            fill_fan(&g, c->right, c->right_width, c->right_rows,
                c->right_fan, c->skew, true);
        fill_fan(&g, c->cold, c->width, c->rows, c->self_fan, c->self_skew,
            true);
        CHECK(!until_done(g.raw));
        image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
        CHECK(a && b);
        image_of(f.s, c->head, a);
        image_of(g.raw, c->head, b);
        CHECK((a->count > 0 || (c->right && !c->right_rows) ||
            (PAIRED(c) && c->width && !c->rows) ||
            strstr(c->name, "all_filtered")) && image_equal(a, b));
        if (join_reduce || c->cold_right || composite || c->later ||
            PAIRED(c)) {
            hooks_clear();
            CHECK(!until_done(g.s));
            CHECK((!join_reduce || reduce_checkpoints > 0) &&
                join_checkpoints > 0 && !checkpoints);
            image_of(g.s, c->head, a);
            CHECK(image_equal(a, b));
        }
        free(a);
        free(b);
        fixture_destroy(&g);
    }
    fixture_destroy(&f);
    snapshot_first(c, via);
}

/* ---- stops --------------------------------------------------------------- */

static uint64_t
child_checkpoints(int child)
{
    return child == 1 ? reduce_checkpoints : child == 2 ? join_checkpoints
           : checkpoints;
}

static uint64_t
calibrate(const qcase_t *c, via_t via, int child)
{
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, via);
    hooks_clear();
    CHECK(!until_done(f.s));
    uint64_t n = child_checkpoints(child);
    fixture_destroy(&f);
    return n;
}

/* Stops at every checkpoint of the scan (child 0), of the REDUCE (1) or of
 * the JOIN (2) that consumes its output. */
static void
stop_case(const qcase_t *c, via_t via, int mode, int child)
{
    static const char *names[3][2] = {
        {"cancel", "work"}, {"reduce_cancel", "reduce_work"},
        {"join_cancel", "join_work"}
    };
    set_where(c, via, names[child][mode - 1]);
    uint64_t n = calibrate(c, via, child);
    CHECK(n > 0);
    /* Stops after the scan of a cold right input began, before its JOIN. */
    uint64_t in_right = 0;
    for (uint64_t k = 1; k <= n; k++) {
        fixture_t f;
        fixture(&f, case_text(c));
        prepare(&f, c, via);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        hooks_clear();
        stop_at = k;
        stop_mode = mode;
        stop_child = child;
        int rc = until_done(f.s);
        stop_child = 0;
        CHECK(stop_hit);
        in_right += right_scan_seen && checkpoints_before_right > 0 &&
            join_checkpoints == joins_before_right;
        /* The control is polled at the checkpoint itself: none follows. */
        CHECK(child_checkpoints(child) == k);
        int code = mode == 1 ? WL_EVALUATION_CONTROL_CANCELLED
            : WL_EVALUATION_CONTROL_WORK_LIMIT;
        if (rc != code)
            fprintf(stderr, "%s: k=%llu rc=%d\n", where,
                (unsigned long long)k, rc);
        CHECK(rc == code);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.control, &report));
        CHECK(report.result == code && (int)report.stop_reason == code);
        CHECK(head_rows(f.s, c->head) == 0);
        if (reserved(&f) != before)
            fprintf(stderr, "%s: k=%llu phase %d reserved %llu before %llu\n",
                where, (unsigned long long)k, (int)last_phase,
                (unsigned long long)reserved(&f), (unsigned long long)before);
        CHECK(reserved(&f) == before);
        CHECK(!wl_session_budget_denied(f.s));
        if (mode == 1 && k % 5 == 0) {
            /* Destroy after the cancellation, without a reset. A resident
             * controlled session refuses that after a work-limit stop. */
            fixture_destroy(&f);
            continue;
        }
        hooks_clear();
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
        expect_heads(&f, c);
        fixture_destroy(&f);
    }
    /* In a self or both case the sweep of the scans stops inside the
     * second one, after the first installed its output. */
    CHECK(child || !PAIRED(c) || in_right > 0);
}

/* The scan runs its rows within one public call; its first EAGAIN return
 * after the last row is the latest park a caller sees. There the session
 * refuses checked destruction; after a cancellation the STEP ends and the
 * session is destroyed with every reservation returned. */
static void
parked_destroy_case(const qcase_t *c)
{
    set_where(c, VIA_LOAD, "parked_destroy");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    hooks_clear();
    int rc = EAGAIN;
    for (unsigned i = 0; rc == EAGAIN && !checkpoints; i++) {
        CHECK(i < 200000);
        rc = wl_session_step(f.s);
    }
    CHECK(rc == EAGAIN && checkpoints &&
        last_phase == WL_COLUMNAR_COLD_SCAN_ATTEMPT_WRITER_END);
    wl_session_t *s = f.s;
    CHECK(wl_session_try_destroy(&s) == EBUSY && s == f.s);
    wl_evaluation_control_request_cancel(f.control);
    rc = until_done(f.s);
    CHECK(rc == 0 || rc == WL_EVALUATION_CONTROL_CANCELLED);
    fixture_destroy(&f);
}

/* Parked inside the controlled JOIN that reads the copy of a cold right input
 * (#2301), after any JOIN before it: the session refuses checked destruction
 * while the copy is held; after a cancellation the STEP ends with every
 * reservation returned, and a later STEP gives the uncontrolled heads. With
 * reduce, the park is the first return after the REDUCE after the JOIN
 * started, before the RELEASE that drops the copy; as after a scan's last row,
 * the cancellation may come too late to stop the STEP. */
static void
parked_join_case(const qcase_t *c, bool reduce)
{
    set_where(c, VIA_SEAL, reduce ? "parked_reduce" : "parked_join");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    int rc = EAGAIN;
    for (unsigned i = 0; rc == EAGAIN && !(reduce ? reduce_checkpoints :
        right_scan_seen && join_checkpoints > joins_before_right); i++) {
        CHECK(i < 200000);
        rc = wl_session_step(f.s);
    }
    CHECK(rc == EAGAIN && join_checkpoints && right_scan_seen);
    CHECK(!reduce || reduce_checkpoints);
    wl_session_t *s = f.s;
    CHECK(wl_session_try_destroy(&s) == EBUSY && s == f.s);
    wl_evaluation_control_request_cancel(f.control);
    rc = until_done(f.s);
    if (rc != WL_EVALUATION_CONTROL_CANCELLED && (!reduce || rc))
        fprintf(stderr, "%s: rc %d\n", where, rc);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED || (reduce && !rc));
    /* A STEP the cancellation missed holds its published heads. */
    CHECK(!rc || (head_rows(f.s, c->head) == 0 && reserved(&f) == before));
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* Parked at the STEP's first return, before the scan of a cold right input
 * after the left input's prefix began: the session refuses checked
 * destruction; after a cancellation the STEP ends with every reservation
 * returned, or, with resume, the STEP resumes and completes, and either way
 * the session then gives the uncontrolled heads. */
static void
parked_prefix_case(const qcase_t *c, bool resume)
{
    set_where(c, VIA_SEAL, resume ? "parked_prefix_resume" : "parked_prefix");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    int rc = wl_session_step(f.s);
    CHECK(rc == EAGAIN && !checkpoints && !right_scan_seen &&
        !join_checkpoints);
    wl_session_t *s = f.s;
    CHECK(wl_session_try_destroy(&s) == EBUSY && s == f.s);
    if (resume) {
        CHECK(!until_done(f.s) && right_scan_seen && join_checkpoints);
        expect_heads(&f, c);
        fixture_destroy(&f);
        return;
    }
    wl_evaluation_control_request_cancel(f.control);
    rc = until_done(f.s);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* An allocation the controlled JOIN cannot make while the copy of its cold
 * right input is held: the STEP fails, the copy is dropped, and a later
 * STEP gives the uncontrolled heads. With `before_scan`, the failing
 * allocation is the first one of an earlier JOIN, before the scan; without
 * it, the first one of the JOIN that reads the copy. The hook fails every
 * allocation after the first that it fails. */
static void
join_fault_at(const qcase_t *c, bool before_scan)
{
    set_where(c, VIA_SEAL, before_scan ? "join_fault_first" : "join_fault");
    int skip = 0;
    if (c->second && !before_scan) {
        fixture_t f;
        fixture(&f, case_text(c));
        prepare(&f, c, VIA_SEAL);
        hooks_clear();
        allocations_before_right = -1;
        wl_columnar_join_test_attempt_fail_allocation = JOIN_ALLOCATION_BOUND;
        CHECK(!until_done(f.s));
        wl_columnar_join_test_attempt_fail_allocation = -1;
        CHECK(allocations_before_right > 0);
        skip = allocations_before_right;
        fixture_destroy(&f);
    }
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    wl_columnar_join_test_attempt_fail_allocation = skip;
    int rc = until_done(f.s);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    CHECK(rc == ENOMEM && right_scan_seen == !before_scan);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

static void
join_fault_case(const qcase_t *c)
{
    join_fault_at(c, false);
    if (c->second) join_fault_at(c, true);
}

/* Two cold inputs in one rule, the first JOIN reading the second: both
 * seals are admitted under control in either order, and the STEP scans
 * the first input and then the copy of the second, and gives what the
 * uncontrolled session with both sealed gives. */
static void
cold_both_case(bool left_first)
{
    snprintf(where_buf, sizeof(where_buf), "cold_both/%s",
        left_first ? "left_first" : "right_first");
    where = where_buf;
    const char *text = ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
        ".decl out(x:int64,z:int64)\nout(x,z) :- a(x,y), c(y,z).\n";
    const char *first = left_first ? "a" : "c";
    const char *second = left_first ? "c" : "a";
    fixture_t f;
    fixture(&f, text);
    fill(&f, "a", 2, 20, true);
    fill(&f, "c", 2, 20, true);
    CHECK(wl_columnar_session_seal_join_input(f.raw, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.raw, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(!until_done(f.raw));
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(checkpoints_before_right > 0 && right_scan_seen &&
        right_scans == 1);
    image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
    CHECK(a && b);
    image_of(f.s, "out", a);
    image_of(f.raw, "out", b);
    CHECK(a->count > 0 && image_equal(a, b));
    free(a);
    free(b);
    fixture_destroy(&f);
}

#define SECOND_TEXT ".decl a(x:int64,y:int64,w:int64)\n" \
        ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n" \
        "out(x,z) :- a(x,y,w), a(y,v,u), c(v,z).\n"

/* Two cold inputs of a rule whose later JOIN reads one, the earlier JOIN
 * reading the other with itself: under control both seals are admitted, in
 * either order, and the STEP gives what an uncontrolled session with both
 * sealed gives. The copy of the input of the earlier JOIN is scanned at that
 * JOIN, then dropped, and the copy of the other at the later one. */
static void
cold_both_later_case(bool left_first)
{
    snprintf(where_buf, sizeof(where_buf), "cold_both_later/%s",
        left_first ? "left_first" : "right_first");
    where = where_buf;
    const char *first = left_first ? "a" : "c";
    const char *second = left_first ? "c" : "a";
    fixture_t f;
    fixture(&f, SECOND_TEXT);
    fill(&f, "a", 3, 20, true);
    fill(&f, "c", 2, 20, true);
    CHECK(wl_columnar_session_seal_join_input(f.raw, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.raw, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(!until_done(f.raw));
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(right_scan_seen && !joins_before_right && right_scans == 2);
    image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
    CHECK(a && b);
    image_of(f.s, "out", a);
    image_of(f.raw, "out", b);
    CHECK(a->count > 0 && image_equal(a, b));
    free(a);
    free(b);
    fixture_destroy(&f);
}

/* A later JOIN of a cold right input whose STRING left key meets the cold
 * input's INT64 key: the uncontrolled session admits the seal or load and
 * its STEP returns ENOTSUP; the controlled one refuses it, and its STEP
 * returns what it returns in a session that never tried. The parser
 * refuses a variable over a STRING and an INT64 column, so the key comes
 * from an edited plan. Kind 0 has a JOIN of the resident input before that
 * one, kind 1 with a right filter, and in kind 2 the earlier JOIN reads
 * the cold input too. */
static void
key_type_case(via_t via, int kind)
{
    static const char *const kinds[3] = {"", "/filtered", "/twice"};
    snprintf(where_buf, sizeof(where_buf), "key_type/%s%s",
        via == VIA_SEAL ? "seal" : "load", kinds[kind]);
    where = where_buf;
    static const char *const texts[3] = {
        ".decl a(x:int64,y:int64,s:symbol)\n"
        ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
        "a(1,2,\"p\"). a(2,3,\"q\"). a(3,1,\"p\").\n"
        "out(x,z) :- a(x,y,s), a(y,v,u), c(v,z).\n",
        ".decl a(x:int64,y:int64,s:symbol)\n"
        ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
        "a(1,2,\"p\"). a(2,3,\"q\"). a(3,1,\"p\").\n"
        "out(x,z) :- a(x,y,s), a(y,v,\"p\"), c(v,z).\n",
        ".decl a(x:int64,y:int64,s:symbol)\n"
        ".decl c(v:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
        "a(1,2,\"p\"). a(2,3,\"q\"). a(3,1,\"p\").\n"
        "out(x,u) :- a(x,y,s), c(y,z), c(z,u).\n"
    };
    const char *text = texts[kind];
    fixture_t f;
    plan_edit = 4;
    fixture(&f, text);
    char got[16];
    ops_of(&f, got);
    CHECK(!strcmp(got, "VJJC"));
    const wl_plan_relation_t *rp = &f.plan->strata[0].relations[0];
    CHECK(!rp->ops[1].right_filter_expr.size == (kind != 1));
    CHECK(!strcmp(rp->ops[1].right_relation, kind == 2 ? "c" : "a"));
    if (via == VIA_SEAL) {
        fill(&f, "c", 2, 4, true);
        CHECK(wl_columnar_session_seal_join_input(f.raw, "c", NULL, NULL) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_seal_join_input(f.s, "c", NULL, NULL) ==
            WL_COLUMNAR_SPILL_UNSUPPORTED);
    } else {
        CHECK(load(f.raw, "c", 2, 4) == WL_COLUMNAR_SPILL_OK);
        CHECK(load(f.s, "c", 2, 4) == WL_COLUMNAR_SPILL_UNSUPPORTED);
    }
    CHECK(until_done(f.raw) == ENOTSUP);
    hooks_clear();
    int rc = until_done(f.s);
    CHECK(!checkpoints);
    fixture_t g;
    plan_edit = 4;
    fixture(&g, text);
    if (via == VIA_SEAL) fill(&g, "c", 2, 4, false);
    int expected = until_done(g.s);
    if (rc != expected)
        fprintf(stderr, "%s: rc %d, unsealed %d\n", where, rc, expected);
    CHECK(rc == expected);
    fixture_destroy(&g);
    fixture_destroy(&f);
}

/* A later JOIN of a cold right input over a resident input declared but
 * never inserted: the earlier JOIN's output has no column, which the
 * uncontrolled JOIN of the cold input refuses at its STEP with ENOTSUP;
 * the controlled STEP returns ENOTSUP too, before the scan, with every
 * reservation returned. */
static void
second_absent_case(via_t via, const char *name)
{
    snprintf(where_buf, sizeof(where_buf), "second_absent/%s/%s", name,
        via == VIA_SEAL ? "seal" : "load");
    where = where_buf;
    const qcase_t *c = find_qcase(name);
    qcase_t absent = *c;
    absent.right_rows = 0;
    fixture_t f;
    fixture(&f, case_text(&absent));
    prepare(&f, &absent, via);
    CHECK(until_done(f.raw) == ENOTSUP);
    uint64_t before = reserved(&f);
    hooks_clear();
    CHECK(until_done(f.s) == ENOTSUP);
    CHECK(!checkpoints && join_checkpoints > 0);
    CHECK(head_rows(f.s, "out") == 0 && reserved(&f) == before);
    fixture_destroy(&f);
}

static void
twice_third_case(via_t via, bool populated)
{
    where = "twice_third";
    fixture_t f;
    fixture(&f, ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
        ".decl b(z:int64,v:int64)\n.decl out(x:int64,u:int64)\n"
        "out(x,u) :- a(x,y), c(y,z), b(z,v), c(v,u).\n");
    if (populated) fill(&f, "b", 2, 13, true);
    if (via == VIA_SEAL) fill(&f, "c", 2, 13, true);
    cold_input(&f, "c", 2, 13, 0, false, via);
    int expected = populated ? 0 : ENOTSUP;
    CHECK(until_done(f.raw) == expected);
    hooks_clear();
    uint64_t held = reserved(&f);
    CHECK(until_done(f.s) == expected);
    if (populated) CHECK(checkpoints && join_checkpoints);
    else CHECK(!checkpoints && held == reserved(&f));
    CHECK(!head_rows(f.raw, "out") && !head_rows(f.s, "out"));
    if (populated) snapshot_check(&f);
    fixture_destroy(&f);
}

/* A repeated cold right input can join against an empty declared
 * left. An intervening read of the absent left as a right input still
 * returns ENOTSUP in both sessions at STEP. */
static void
twice_absent_case(via_t via, const char *name, int raw_rc)
{
    snprintf(where_buf, sizeof(where_buf), "twice_absent/%s/%s", name,
        via == VIA_SEAL ? "seal" : "load");
    where = where_buf;
    const qcase_t *c = find_qcase(name);
    fixture_t f;
    fixture(&f, case_text(c));
    if (via == VIA_SEAL) fill(&f, c->cold, c->width, c->rows, true);
    cold_input(&f, c->cold, c->width, c->rows, 0, false, via);
    CHECK(until_done(f.raw) == raw_rc);
    hooks_clear();
    uint64_t held = reserved(&f);
    CHECK(until_done(f.s) == raw_rc);
    if (raw_rc) {
        CHECK(!checkpoints && held == reserved(&f));
        CHECK(!head_rows(f.raw, "out") && !head_rows(f.s, "out"));
    } else {
        CHECK(checkpoints && join_checkpoints);
        CHECK(!head_rows(f.raw, "out") && !head_rows(f.s, "out"));
        const col_rel_t *a = session_find_rel((wl_col_session_t *)f.s, "out");
        const col_rel_t *b = session_find_rel((wl_col_session_t *)f.raw, "out");
        CHECK(a && b && a->ncols == b->ncols);
        for (uint32_t col = 0; col < a->ncols; col++)
            CHECK((a->column_types ? a->column_types[col] :
                WIRELOG_TYPE_INT64) ==
                (b->column_types ? b->column_types[col] : WIRELOG_TYPE_INT64));
        snapshot_check(&f);
    }
    fixture_destroy(&f);
}

/* A self-JOIN whose later JOIN of the copy has a STRING left key against
 * the cold input's INT64 key, from an edited plan, after the copy's first
 * JOIN (kind 0) or a JOIN of a resident input (1): the uncontrolled session
 * admits the seal and its STEP returns ENOTSUP; the controlled one refuses
 * the seal, and its STEP returns what it returns in a session that never
 * tried. */
static void
self_key_type_case(int kind)
{
    snprintf(where_buf, sizeof(where_buf), "self_key_type/%s",
        kind ? "between" : "twice");
    where = where_buf;
    static const char *const texts[2] = {
        ".decl c(x:int64,y:int64,s:symbol)\n.decl out(x:int64,u:int64)\n"
        "c(1,2,\"p\"). c(2,3,\"q\"). c(3,1,\"p\").\n"
        "out(x,u) :- c(x,y,s), c(y,z,t), c(z,u,w).\n",
        ".decl c(x:int64,y:int64,s:symbol)\n"
        ".decl a(y:int64,z:int64,t:symbol)\n.decl out(x:int64,u:int64)\n"
        "c(1,2,\"p\"). c(2,3,\"q\"). c(3,1,\"p\").\n"
        "a(2,3,\"q\"). a(3,1,\"p\"). a(1,2,\"p\").\n"
        "out(x,u) :- c(x,y,s), a(y,z,t), c(z,u,w).\n"
    };
    fixture_t f;
    plan_edit = 4;
    fixture(&f, texts[kind]);
    char got[16];
    ops_of(&f, got);
    CHECK(!strcmp(got, "VJJC"));
    const wl_plan_relation_t *rp = &f.plan->strata[0].relations[0];
    CHECK(!strcmp(rp->ops[0].relation_name, "c") &&
        !strcmp(rp->ops[1].right_relation, kind ? "a" : "c") &&
        !strcmp(rp->ops[2].right_relation, "c"));
    CHECK(wl_columnar_session_seal_join_input(f.raw, "c", NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, "c", NULL, NULL) ==
        WL_COLUMNAR_SPILL_UNSUPPORTED);
    CHECK(until_done(f.raw) == ENOTSUP);
    hooks_clear();
    int rc = until_done(f.s);
    CHECK(!checkpoints);
    fixture_t g;
    plan_edit = 4;
    fixture(&g, texts[kind]);
    int expected = until_done(g.s);
    if (rc != expected)
        fprintf(stderr, "%s: rc %d, unsealed %d\n", where, rc, expected);
    CHECK(rc == expected);
    fixture_destroy(&g);
    fixture_destroy(&f);
}

/* A self-JOIN of one cold input followed by a JOIN of another: both seals
 * are admitted under control, in either order, and the STEP gives what an
 * uncontrolled session with both sealed gives; the copy of the input of the
 * self-JOIN is scanned, then dropped, and the copy of the other one. */
static void
cold_self_both_case(bool self_first)
{
    snprintf(where_buf, sizeof(where_buf), "cold_self_both/%s",
        self_first ? "self_first" : "other_first");
    where = where_buf;
    const char *text = ".decl c(x:int64,y:int64)\n.decl d(z:int64,u:int64)\n"
        ".decl out(x:int64,u:int64)\n"
        "out(x,u) :- c(x,y), c(y,z), d(z,u).\n";
    const char *first = self_first ? "c" : "d";
    const char *second = self_first ? "d" : "c";
    fixture_t f;
    fixture(&f, text);
    fill(&f, "c", 2, 20, true);
    fill(&f, "d", 2, 20, true);
    CHECK(wl_columnar_session_seal_join_input(f.raw, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.raw, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.s, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(!until_done(f.raw));
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(checkpoints > 0 && right_scan_seen && right_scans == 2);
    image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
    CHECK(a && b);
    image_of(f.s, "out", a);
    image_of(f.raw, "out", b);
    CHECK(a->count > 0 && image_equal(a, b));
    free(a);
    free(b);
    fixture_destroy(&f);
}

/* Two cold inputs whose rule's later JOIN of the second has a STRING left
 * key against the second's INT64 key, from an edited plan: the
 * uncontrolled session admits both seals and its STEP returns ENOTSUP;
 * under control the first input sealed first is admitted and the second
 * refused (kind 0), or the second, sealed first, is refused (kind 1), and
 * the STEP returns what it returns in a session with only the admitted
 * input sealed. */
static void
both_key_type_case(int kind)
{
    snprintf(where_buf, sizeof(where_buf), "both_key_type/%s",
        kind ? "right_first" : "left_first");
    where = where_buf;
    const char *text = ".decl a(x:int64,y:int64,s:symbol)\n"
        ".decl c(y:int64,z:int64,t:symbol)\n.decl out(x:int64,u:int64)\n"
        "a(1,2,\"p\"). a(2,3,\"q\"). a(3,1,\"p\").\n"
        "c(2,3,\"q\"). c(3,1,\"p\"). c(1,2,\"p\").\n"
        "out(x,u) :- a(x,y,s), c(y,z,t), c(z,u,w).\n";
    fixture_t f;
    plan_edit = 4;
    fixture(&f, text);
    char got[16];
    ops_of(&f, got);
    CHECK(!strcmp(got, "VJJC"));
    const wl_plan_relation_t *rp = &f.plan->strata[0].relations[0];
    CHECK(!strcmp(rp->ops[0].relation_name, "a") &&
        !strcmp(rp->ops[1].right_relation, "c") &&
        !strcmp(rp->ops[2].right_relation, "c"));
    const char *first = kind ? "c" : "a", *second = kind ? "a" : "c";
    CHECK(wl_columnar_session_seal_join_input(f.raw, first, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(wl_columnar_session_seal_join_input(f.raw, second, NULL, NULL) ==
        WL_COLUMNAR_SPILL_OK);
    CHECK(until_done(f.raw) == ENOTSUP);
    CHECK(wl_columnar_session_seal_join_input(f.s, first, NULL, NULL) ==
        (kind ? WL_COLUMNAR_SPILL_UNSUPPORTED : WL_COLUMNAR_SPILL_OK));
    if (!kind)
        CHECK(wl_columnar_session_seal_join_input(f.s, second, NULL,
            NULL) == WL_COLUMNAR_SPILL_UNSUPPORTED);
    hooks_clear();
    int rc = until_done(f.s);
    CHECK(!checkpoints == !!kind);
    fixture_t g;
    plan_edit = 4;
    fixture(&g, text);
    if (!kind)
        CHECK(wl_columnar_session_seal_join_input(g.s, "a", NULL, NULL) ==
            WL_COLUMNAR_SPILL_OK);
    int expected = until_done(g.s);
    if (rc != expected)
        fprintf(stderr, "%s: rc %d, sealed first only %d\n", where, rc,
            expected);
    CHECK(rc == expected);
    fixture_destroy(&g);
    fixture_destroy(&f);
}

/* Seal or load the repeated right input before loading the left. */
static void
both_late_left_case(via_t via)
{
    snprintf(where_buf, sizeof(where_buf), "both_late_left/%s",
        via == VIA_SEAL ? "seal" : "load");
    where = where_buf;
    const char *text = ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
        ".decl out(x:int64,u:int64)\nout(x,u) :- a(x,y), c(y,z), c(z,u).\n";
    fixture_t f;
    fixture(&f, text);
    if (via == VIA_SEAL) fill(&f, "c", 2, 20, true);
    cold_input(&f, "c", 2, 20, 0, false, via);
    CHECK(load(f.raw, "a", 2, 20) == WL_COLUMNAR_SPILL_OK);
    CHECK(load(f.s, "a", 2, 20) == WL_COLUMNAR_SPILL_OK);
    CHECK(!until_done(f.raw));
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(checkpoints > 0 && right_scan_seen);
    image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
    CHECK(a && b);
    image_of(f.s, "out", a);
    image_of(f.raw, "out", b);
    CHECK(a->count > 0 && image_equal(a, b));
    free(a);
    free(b);
    fixture_destroy(&f);
}

/* The head rows of a program over a resident input c of skewed rows. */
static uint32_t
skewed_rows(const char *text)
{
    fixture_t g;
    fixture(&g, text);
    fill_fan(&g, "c", 3, 20, 0, true, false);
    CHECK(!until_done(g.s));
    uint32_t n = head_rows(g.s, "out");
    fixture_destroy(&g);
    return n;
}

/* The copies scanned by the start of the nth JOIN of the rule: one, or in
 * a case that reads two inputs in turns, one at each change of input. */
static uint64_t
copies_by(const fixture_t *f, const qcase_t *c, uint64_t n)
{
    if (!c->copies) return 1;
    const wl_plan_relation_t *rp = &f->plan->strata[0].relations[0];
    uint64_t copies = 0, joins = 0;
    const char *read = NULL;
    for (uint32_t i = 0; i < rp->op_count && joins < n; i++) {
        if (rp->ops[i].op != WL_PLAN_OP_JOIN) continue;
        joins++;
        copies += !read || strcmp(read, rp->ops[i].right_relation) != 0;
        read = rp->ops[i].right_relation;
    }
    return copies;
}

/* An allocation that the nth JOIN attempt of the rule cannot make, its
 * first one, after an earlier JOIN read the copy of the cold right input:
 * the STEP fails, the copy is dropped, and a later STEP gives the
 * uncontrolled heads. */
static void
join_fault_nth(const qcase_t *c, uint64_t n)
{
    char what[32];
    snprintf(what, sizeof(what), "join_fault_%llu", (unsigned long long)n);
    set_where(c, VIA_SEAL, what);
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    hooks_clear();
    join_latch = n;
    allocations_before_latch = -1;
    wl_columnar_join_test_attempt_fail_allocation = JOIN_ALLOCATION_BOUND;
    CHECK(!until_done(f.s));
    wl_columnar_join_test_attempt_fail_allocation = -1;
    CHECK(join_starts >= n && allocations_before_latch > 0);
    int skip = allocations_before_latch;
    fixture_destroy(&f);
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    wl_columnar_join_test_attempt_fail_allocation = skip;
    int rc = until_done(f.s);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    join_latch = 0;
    CHECK(rc == ENOMEM && right_scans == copies_by(&f, c, n) &&
        join_starts == n);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* A drop of the held copy that fails once, as a charge that the action's grant
 * cannot pay fails: the nth drop of the STEP, the first of a case that reads
 * two inputs in turns at its first change of input and the last at RELEASE.
 * The drop is retried, the STEP completes without a stop, as many copies are
 * scanned as without the fault, and the heads are the uncontrolled ones. */
static void
drop_fault_case(const qcase_t *c, int n)
{
    char what[32];
    snprintf(what, sizeof(what), "drop_fault_%d", n);
    set_where(c, VIA_SEAL, what);
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    hooks_clear();
    wl_columnar_eval_stack_test_fail_cold_right_drop = n;
    int rc = until_done(f.s);
    int left = wl_columnar_eval_stack_test_fail_cold_right_drop;
    wl_columnar_eval_stack_test_fail_cold_right_drop = -1;
    if (rc || left != -1)
        fprintf(stderr, "%s: rc %d, countdown %d\n", where, rc, left);
    CHECK(!rc && left == -1);
    CHECK(right_scans == (c->copies ? c->copies : 1));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* Parked inside the nth JOIN attempt of the rule, after a checkpoint of
 * it, with the copy of the cold right input held for an earlier JOIN: the
 * session refuses checked destruction; after a cancellation the STEP ends
 * with every reservation returned, and a later STEP gives the uncontrolled
 * heads. */
static void
parked_later_join_case(const qcase_t *c, uint64_t n)
{
    char what[32];
    snprintf(what, sizeof(what), "parked_join_%llu", (unsigned long long)n);
    set_where(c, VIA_SEAL, what);
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    join_latch = n;
    int rc = EAGAIN;
    for (unsigned i = 0; rc == EAGAIN && !(join_starts >= n &&
        join_checkpoints > joins_before_latch + 1); i++) {
        CHECK(i < 200000);
        rc = wl_session_step(f.s);
    }
    join_latch = 0;
    CHECK(rc == EAGAIN && right_scans == copies_by(&f, c, n) &&
        join_starts == n);
    wl_session_t *s = f.s;
    CHECK(wl_session_try_destroy(&s) == EBUSY && s == f.s);
    wl_evaluation_control_request_cancel(f.control);
    rc = until_done(f.s);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* Parked inside a JOIN before the one that reads the copy of a cold right
 * input, before the scan began: the session refuses checked destruction;
 * after a cancellation the STEP ends with every reservation returned, and a
 * later STEP gives the uncontrolled heads. */
static void
parked_first_join_case(const qcase_t *c)
{
    set_where(c, VIA_SEAL, "parked_first_join");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    int rc = EAGAIN;
    for (unsigned i = 0; rc == EAGAIN && !join_checkpoints; i++) {
        CHECK(i < 200000);
        rc = wl_session_step(f.s);
    }
    CHECK(rc == EAGAIN && join_checkpoints && !right_scan_seen);
    wl_session_t *s = f.s;
    CHECK(wl_session_try_destroy(&s) == EBUSY && s == f.s);
    wl_evaluation_control_request_cancel(f.control);
    rc = until_done(f.s);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && !right_scan_seen);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* A cancellation the control first sees inside a spill read. */
static void
read_cancel_case(const qcase_t *c)
{
    set_where(c, VIA_LOAD, "read_cancel");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    read_cancel_control = f.control;
    read_cancel = true;
    int rc = until_done(f.s);
    read_cancel_control = NULL;
    CHECK(!read_cancel);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

static void
read_fault_case(const qcase_t *c)
{
    set_where(c, VIA_LOAD, "read_fault");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    read_fault = 1;
    int rc = until_done(f.s);
    CHECK(!read_fault);
    CHECK(rc == EIO);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* In a self or both case, a cancellation requested at the first checkpoint of
 * the scan of the copy, after the scan of the first input installed its
 * output, which the scan's next spill read sees; and a fault injected into the
 * first spill read of that scan, calibrated by a run that counts the reads
 * before it. */
static void
read_cancel_right_case(const qcase_t *c)
{
    set_where(c, VIA_LOAD, "read_cancel_right");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    read_cancel_control = f.control;
    right_read_cancel = true;
    int rc = until_done(f.s);
    read_cancel_control = NULL;
    CHECK(!right_read_cancel && !read_cancel);
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && right_scan_seen &&
        checkpoints_before_right > 0 && right_scans == right_latch - 1);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

static void
read_fault_right_case(const qcase_t *c)
{
    set_where(c, VIA_LOAD, "read_fault_right");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    hooks_clear();
    read_ios = 0;
    CHECK(!until_done(f.s));
    CHECK(right_scan_seen && reads_before_right > 0 &&
        read_ios > reads_before_right);
    unsigned fault = (unsigned)reads_before_right + 1u;
    fixture_destroy(&f);
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    read_ios = 0;
    read_fault = fault;
    int rc = until_done(f.s);
    CHECK(!read_fault && rc == EIO && right_scan_seen &&
        right_scans == right_latch - 1);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* Governor denials: a blocker leaves `room` bytes free before the STEP. */
static void
denial_case(const qcase_t *c, via_t via)
{
    set_where(c, via, "denial");
    unsigned phases = 0, denials = 0, passes = 0, child_denials = 0;
    unsigned reduce_denials = 0, prefix_denials = 0, right_phases = 0;
    bool child = strchr(c->ops, 'R') || strchr(c->ops, 'J');
    /* A cold right input after the left input's prefix or after an
     * earlier JOIN. */
    bool prefixed = c->cold_right && (c->ops[1] != 'J' || c->second);
    /* In a self or both case, as for a JOIN right after the VARIABLE over
     * a cold first input in the cases tried, some denials come before the
     * first scan's first checkpoint, whose room holds its scratch too. */
    bool early = prefixed || PAIRED(c);
    for (uint64_t room = 0; room <= UINT64_C(256) * 1024 && !passes;
        room += 64) {
        fixture_t f;
        fixture(&f, case_text(c));
        prepare(&f, c, via);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        CHECK(before + room <= BUDGET);
        wl_columnar_memory_reservation_t blocker;
        wl_columnar_memory_reservation_init(&blocker);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                f.governor), BUDGET - before - room, &blocker));
        hooks_clear();
        int rc = until_done(f.s);
        if (!rc) {
            passes++;
            CHECK(!wl_session_budget_denied(f.s));
            CHECK(wl_columnar_memory_release(&blocker));
            expect_heads(&f, c);
            fixture_destroy(&f);
            continue;
        }
        if (rc != ENOSPC)
            fprintf(stderr, "%s: room %llu rc %d\n", where,
                (unsigned long long)room, rc);
        CHECK(rc == ENOSPC);
        CHECK(wl_session_budget_denied(f.s));
        CHECK(head_rows(f.s, c->head) == 0);
        CHECK(reserved(&f) == BUDGET - room);
        /* A denial after the scan, at its output's install, in the REDUCE
         * or JOIN or in the CONSOLIDATE, leaves the scan's last checkpoint
         * behind. */
        if (checkpoints && !child) {
            denials++;
            phases |= 1u << (unsigned)last_phase;
        } else if (checkpoints && !reduce_checkpoints &&
            join_checkpoints == joins_before_right &&
            last_phase != WL_COLUMNAR_COLD_SCAN_ATTEMPT_WRITER_END) {
            denials++;
            phases |= 1u << (unsigned)last_phase;
        }
        /* In a self or both case, the denials inside the scan of the
         * copy, after the scan of the first input and before the JOIN
         * progressed. */
        if (PAIRED(c) && right_scan_seen &&
            checkpoints > checkpoints_before_right &&
            join_checkpoints == joins_before_right)
            right_phases |= 1u << (unsigned)last_phase;
        if (!checkpoints) prefix_denials++;
        /* Denials in an earlier JOIN, before the scan, are not the child's. */
        if (reduce_checkpoints ||
            (checkpoints && join_checkpoints > joins_before_right))
            child_denials++;
        if (reduce_checkpoints) reduce_denials++;
        CHECK(wl_columnar_memory_release(&blocker));
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
        expect_heads(&f, c);
        fixture_destroy(&f);
    }
    CHECK(passes == 1);
    /* The last checkpoint before each denial names the action it stopped:
     * scratch, output, reader, the writer's drain after WRITER_END, and on the
     * loading route a row read that loads a segment. Before a REDUCE or a JOIN
     * a denial after WRITER_END is not told apart from the later ones, so
     * WRITER_END is not required there. After the left input's prefix, some
     * denials come before the scan began, and in the case run here none at the
     * scratch: the room that the prefix needs also holds the scan's scratch,
     * so the scratch is not required there, nor in a self or both case, where
     * in the cases run some denials come before the first scan's first
     * checkpoint and the room they need holds its scratch. */
    CHECK(!early || prefix_denials);
    unsigned want = (early ? 0u :
        1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_SCRATCH) |
        1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_OUTPUT_CREATE |
        1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_READER |
        (child ? 0u : 1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_WRITER_END) |
        (via == VIA_LOAD ? 1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_ROWS : 0u);
    if ((phases & want) != want)
        fprintf(stderr, "%s: denials %u phases %#x\n", where, denials,
            phases);
    CHECK(denials && (phases & want) == want);
    /* In a self or both case some denials stop the scan of the copy at its
     * output and at its reader. */
    unsigned right_want = 1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_OUTPUT_CREATE |
        1u << WL_COLUMNAR_COLD_SCAN_ATTEMPT_READER;
    if (PAIRED(c) && (right_phases & right_want) != right_want)
        fprintf(stderr, "%s: right phases %#x\n", where, right_phases);
    CHECK(!PAIRED(c) || (right_phases & right_want) == right_want);
    /* Before a REDUCE or a JOIN some denials come after that child
     * started. */
    CHECK(!child || child_denials);
    /* After a JOIN some denials come inside the REDUCE over its output. */
    CHECK(!(strchr(c->ops, 'J') && strchr(c->ops, 'R')) || reduce_denials);
}

/* A full STEP consumes the same work on both routes, and one unit less
 * stops it.  The total itself differs between toolchains (582040 with gcc
 * and clang on Linux, 568600 with MSVC), so it is not pinned. */
static uint64_t
exact_case(const qcase_t *c, via_t via)
{
    set_where(c, via, "exact");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, via);
    CHECK(!until_done(f.s));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.control, &report));
    uint64_t expected = report.consumed;
    CHECK(expected > 0);
    fixture_destroy(&f);

    fixture(&f, case_text(c));
    prepare(&f, c, via);
    CHECK(!wl_evaluation_control_configure(f.control, expected - 1));
    CHECK(until_done(f.s) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_configure(f.control, expected));
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!until_done(f.s));
    fixture_destroy(&f);
    return expected;
}

/* ---- aggregates ---------------------------------------------------------- */

/* Rows of the overflow case: a group whose SUM overflows at its second row,
 * then rows of another group. */
#define OVERFLOW_ROWS 12u

static void
overflow_row(uint32_t i, int64_t row[2])
{
    row[0] = i < 2 ? 1 : 2;
    row[1] = i == 0 ? INT64_MAX : i == 1 ? 1 : (int64_t)i;
}

static wl_columnar_spill_status_t
overflow_load(wl_session_t *s)
{
    wl_columnar_spill_status_t st = wl_columnar_session_begin_cold_input(s,
            "c");
    for (uint32_t i = 0; st == WL_COLUMNAR_SPILL_OK && i < OVERFLOW_ROWS;
        i += 3) {
        int64_t chunk[6];
        for (uint32_t r = 0; r < 3; r++)
            overflow_row(i + r, &chunk[2 * r]);
        st = wl_columnar_session_append_cold_input(s, "c", chunk, 3, 2);
    }
    return st == WL_COLUMNAR_SPILL_OK ?
           wl_columnar_session_finish_cold_input(s, "c") : st;
}

/* SUM overflow returns ERANGE on both sessions and publishes nothing. The
 * controlled route reads every row before its REDUCE starts, the
 * uncontrolled one stops at the overflowing row: a read fault after that
 * row returns EIO only on the controlled route. */
static void
overflow_case(via_t via, bool fault)
{
    snprintf(where_buf, sizeof(where_buf), "overflow/%s%s",
        via == VIA_SEAL ? "seal" : "load", fault ? "/fault" : "");
    where = where_buf;
    fixture_t f;
    fixture(&f, AGG ".decl out(x:int64,n:int64)\n"
        "out(x,sum(y)) :- c(x,y).\n");
    if (via == VIA_SEAL) {
        for (uint32_t i = 0; i < OVERFLOW_ROWS; i++) {
            int64_t row[2];
            overflow_row(i, row);
            CHECK(!wl_session_insert(f.s, "c", row, 1, 2));
            CHECK(!wl_session_insert(f.raw, "c", row, 1, 2));
        }
        CHECK(wl_columnar_session_seal_join_input(f.raw, "c", NULL, NULL) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_seal_join_input(f.s, "c", NULL, NULL) ==
            WL_COLUMNAR_SPILL_OK);
    } else {
        CHECK(overflow_load(f.raw) == WL_COLUMNAR_SPILL_OK);
        CHECK(overflow_load(f.s) == WL_COLUMNAR_SPILL_OK);
    }
    registry_hash(&f);
    uint64_t before = reserved(&f);
    read_ios = 0;
    CHECK(until_done(f.raw) == ERANGE);
    uint64_t raw_reads = read_ios;
    CHECK(head_rows(f.raw, "out") == 0);
    if (fault) read_fault = (unsigned)raw_reads + 1;
    hooks_clear();
    int rc = until_done(f.s);
    if (fault) {
        CHECK(!read_fault);
        CHECK(rc == EIO);
    } else {
        CHECK(rc == ERANGE && reduce_checkpoints > 0);
    }
    CHECK(head_rows(f.s, "out") == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(until_done(f.s) == ERANGE);
    fixture_destroy(&f);
}

/* The minimum free bytes at which a STEP of one session succeeds. */
static uint64_t
least_room(const qcase_t *c, bool controlled, uint64_t step)
{
    for (uint64_t room = 0; room <= UINT64_C(256) * 1024; room += step) {
        fixture_t f;
        fixture(&f, case_text(c));
        prepare(&f, c, VIA_SEAL);
        uint64_t before = reserved(&f);
        wl_columnar_memory_reservation_t blocker;
        wl_columnar_memory_reservation_init(&blocker);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                f.governor), BUDGET - before - room, &blocker));
        wl_session_t *s = controlled ? f.s : f.raw;
        int rc = until_done(s);
        CHECK(!rc || rc == ENOSPC);
        CHECK(rc ? wl_session_budget_denied(s) && head_rows(s, c->head) == 0
            : !wl_session_budget_denied(s));
        CHECK(wl_columnar_memory_release(&blocker));
        if (rc && controlled) {
            /* As after a work-limit stop, destruction needs a reset. */
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!until_done(f.s));
        }
        fixture_destroy(&f);
        if (!rc) return room;
    }
    CHECK(false);
    return 0;
}

/* The controlled route holds the scan's output, sized from the source rows,
 * beside the REDUCE or JOIN state; the uncontrolled cold aggregate streams
 * the rows into its groups, and the uncontrolled cold JOIN reads them in
 * batches. A budget that admits the uncontrolled STEP can deny the
 * controlled one. */
static void
divergence_case(const char *name)
{
    const qcase_t *c = find_qcase(name);
    set_where(c, VIA_SEAL, "divergence");
    uint64_t raw = least_room(c, false, 256);
    uint64_t controlled = least_room(c, true, 256);
    if (controlled <= raw)
        fprintf(stderr, "%s: raw %llu controlled %llu\n", where,
            (unsigned long long)raw, (unsigned long long)controlled);
    CHECK(controlled > raw);
}

/* ---- later STEPs --------------------------------------------------------- */

/* The controlled JOIN may read a delta of its right input in place of the
 * whole input; the uncontrolled cold JOIN reads the whole input. Rows of
 * the right input can come from program facts and from inserts made before
 * the cold input is sealed or loaded, and the first STEP joins all of them
 * on both routes. A STEP before the seal or load makes either one busy, and
 * after it every insert is refused, so no later STEP sees a new delta. */
static void
right_insert_case(const qcase_t *c, via_t via)
{
    set_where(c, via, "right_insert");
    static const char *text = ".decl c(x:int64,y:int64)\n"
        ".decl r(y:int64,z:int64)\n.decl out(x:int64,y:int64,z:int64)\n"
        "r(3,50). r(10,51). r(4,52).\nout(x,y,z) :- c(x,y), r(y,z).\n";
    fixture_t f;
    fixture(&f, text);
    prepare(&f, c, via);
    CHECK(!until_done(f.raw));
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(join_checkpoints > 0 && head_rows(f.s, c->head) > 0);
    expect_heads(&f, c);
    int64_t row[2] = {1, 2};
    CHECK(wl_session_insert(f.s, c->right, row, 1, 2) == ENOTSUP);
    fixture_destroy(&f);

    fixture(&f, text);
    fill(&f, c->right, c->right_width, c->right_rows, true);
    if (via == VIA_SEAL) fill(&f, c->cold, c->width, c->rows, true);
    CHECK(!until_done(f.s));
    CHECK((via == VIA_SEAL ? wl_columnar_session_seal_join_input(f.s,
        c->cold, NULL, NULL) : load(f.s, c->cold, c->width, c->rows)) ==
        WL_COLUMNAR_SPILL_BUSY);
    fixture_destroy(&f);
}

/* ---- parked stops -------------------------------------------------------- */

/* A resident controlled JOIN and the CONSOLIDATE after it run across many
 * public calls; the cold JOIN reuses both. A cancellation requested between
 * two calls, with the relation in flight, ends the STEP as cancelled and
 * returns every reservation, unless it comes after the STEP's last poll.
 * The session is then destroyed at once on odd parks; on even ones a reset
 * and a new STEP match the uncontrolled session. A work limit is reached
 * only inside a charge, which the stop sweeps cover. */
#define PARKED_JOIN ".decl c(x:int64,y:int64)\n.decl r(y:int64,z:int64)\n" \
        ".decl out(x:int64,y:int64,z:int64)\n" \
        "out(x,y,z) :- c(x,y), r(y,z).\n"

static void
parked_cancel_case(void)
{
    const qcase_t c = {"parked", PARKED_JOIN, "c", 2, 20, "VJC", 0, "out",
                       NULL, "r", 2, 20};
    where = "parked_cancel";
    unsigned stopped = 0, completed = 0;
    for (unsigned park = 1;; park++) {
        CHECK(park < 100000);
        fixture_t f;
        fixture(&f, PARKED_JOIN);
        fill(&f, "r", 2, 20, true);
        fill(&f, "c", 2, 20, true);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        hooks_clear();
        int rc = EAGAIN;
        for (unsigned i = 0; i < park && rc == EAGAIN; i++)
            rc = wl_session_step(f.s);
        if (rc != EAGAIN) {
            /* The STEP completed before this park: every park was tried. */
            CHECK(!rc);
            expect_heads(&f, &c);
            fixture_destroy(&f);
            break;
        }
        const int code = WL_EVALUATION_CONTROL_CANCELLED;
        wl_evaluation_control_request_cancel(f.control);
        rc = until_done(f.s);
        if (rc && rc != code)
            fprintf(stderr, "%s: park %u rc %d\n", where, park, rc);
        /* A cancellation requested after the STEP's last poll lets it
         * complete, and so does every later one. */
        CHECK(!rc || rc == code);
        if (!rc) {
            completed++;
            expect_heads(&f, &c);
            fixture_destroy(&f);
            continue;
        }
        CHECK(!completed);
        stopped += join_checkpoints > 0;
        CHECK(head_rows(f.s, c.head) == 0 && reserved(&f) == before);
        if (park % 2) {
            fixture_destroy(&f);
            continue;
        }
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
        expect_heads(&f, &c);
        fixture_destroy(&f);
    }
    /* Some stops came after the JOIN had started. */
    CHECK(stopped > 0);
}

/* ---- refusals ------------------------------------------------------------ */

typedef struct {
    const char *name;
    const char *text;
    const char *cold;
    uint32_t width;
    bool raw_refuses;   /* The uncontrolled session refuses it too. */
    const char *ops;    /* If set, the rule's op order, and */
    uint32_t keys;      /* the key count of its last JOIN. */
    const char *pre;    /* If set, another cold input, of width pre_width,
                         * sealed or loaded first and admitted. */
    uint32_t pre_width;
} refusal_t;

static const refusal_t refusals[] = {
    {"right_sum", ".decl a(x:int64,y:int64)\n.decl c(y:int64,z:int64)\n"
     ".decl out(x:int64,n:int64)\nout(x,sum(z)) :- a(x,y), c(y,z).\n",
     "c", 2, true},
    {"right_count_after_filter", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- a(x,y), y = 3, c(y,z).\n", "c", 2, true},
    {"right_after_filter", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), y = 3, c(y,z).\n", "c", 2, true},
    /* A self-JOIN refused uncontrolled too: a SUM after it, a constant in
     * the copy's input, a comparison that the planner emits after the JOIN,
     * and an assignment between the atoms, which it emits as a FILTER and a
     * MAP after the JOIN. */
    {"self_sum", ".decl c(x:int64,y:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,sum(z)) :- c(x,y), c(y,z).\n", "c", 2, true},
    {"self_cold_filter", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,y:int64)\nout(x,y) :- c(x,y), c(y,4).\n", "c", 2,
     true, "VJC", 1},
    {"self_compare", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,z:int64)\nout(x,z) :- c(x,y), y < 9, c(y,z).\n",
     "c", 2, true, "VJFMC", 1},
    {"self_map_after", ".decl c(x:int64,y:int64,w:int64)\n"
     ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- c(x,y,w), v = w + 1, c(y,z,v).\n", "c", 3, true,
     "VJFMC", 1},
    /* A cold right input read twice, refused uncontrolled too: a constant
     * in the second JOIN's cold input, over two columns of it and over
     * three, a comparison between the JOINs, a COUNT after them, and two
     * reads on the same key, which the planner emits in another shape. */
    {"right_twice_filter_on_cold", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), c(y,z), c(z,4).\n", "c", 2, true, "VJJC",
     1},
    {"right_twice_filter_cold_keys", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(y:int64,z:int64,v:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), c(y,z,v), c(z,4,u).\n", "c", 3, true,
     "VJJC", 1},
    {"right_twice_compare", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), z < 9, c(z,u).\n", "c", 2, true,
     "VJJFMC", 1},
    {"right_twice_count", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,count(u)) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, true,
     "VJJRC", 1},
    {"right_twice_same_key", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), c(y,z), c(y,u).\n", "c", 2, true},
    /* A COUNT after a later JOIN that reads a cold right input. */
    {"right_second_count", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,count(z)) :- a(x,y,w), a(y,v,u), c(v,z).\n", "c", 2,
     true, "VJJRC", 1},
    /* A right filter and a cold right input, refused uncontrolled too: the
     * filter after a prefix, on the JOIN of the cold input, with two keys at
     * the earlier JOIN or at the cold one, and with the cold input at the
     * first JOIN. A comparison that the planner emits here as a FILTER after
     * the JOINs, with no prefix and one key, is refused as well. */
    {"right_filter_after_prefix", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), w = 7, a(y,3,u), c(u,z).\n", "c", 2,
     true, "VFJJFMC", 1},
    {"right_filter_on_cold", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,v:int64)\n"
     "out(x,v) :- a(x,y,w), a(y,v,u), c(u,3).\n", "c", 2, true,
     "VJJC", 1},
    {"right_filter_keys", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,w,3), c(y,z).\n", "c", 2, true,
     "VJJC", 1},
    {"right_filter_cold_keys", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,x:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,3,u), c(u,x,z).\n", "c", 3, true,
     "VJJC", 2},
    {"right_filter_first_cold", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), c(y,z), a(z,3,u).\n", "c", 2, true,
     "VJJC", 1},
    {"right_compare_after", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y,w), a(y,v,u), u < 9, c(v,z).\n", "c", 2,
     true, "VJJFMC", 1},
    /* A later JOIN with no key, and one with two keys before a COUNT. */
    {"later_cross_join", ".decl c(x:int64,y:int64)\n"
     ".decl r(a:int64,b:int64,c:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- c(x,y), r(y,w,v), r(p,q,u).\n", "c", 2, true,
     "VJJC", 0},
    {"right_later_cross_join", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y,w), c(x,y,z), a(p,q,u).\n", "c", 3, true,
     "VJJC", 0},
    {"later_keys_count", ".decl c(x:int64,y:int64)\n"
     ".decl r(a:int64,b:int64,c:int64)\n.decl out(v:int64,n:int64)\n"
     "out(v,count(u)) :- c(x,y), r(x,w,v), r(x,w,u).\n", "c", 2,
     true, "VJJRC", 2},
    {"right_later_keys_count", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(x:int64,y:int64,z:int64)\n.decl out(x:int64,n:int64)\n"
     "out(x,count(u)) :- a(x,y,w), c(x,p,q), a(x,p,u).\n", "c", 3,
     true, "VJJRC", 2},
    {"cross_join", ".decl c(x:int64,y:int64)\n.decl r(w:int64,z:int64)\n"
     ".decl out(x:int64,z:int64)\nout(x,z) :- c(x,y), r(w,z).\n", "c", 2,
     true, "VJC", 0},
    {"join_sum", ".decl c(x:int64,y:int64)\n.decl r(y:int64,z:int64)\n"
     ".decl out(x:int64,n:int64)\nout(x,sum(z)) :- c(x,y), r(y,z).\n",
     "c", 2, true},
};

#define NREFUSALS (sizeof(refusals) / sizeof(refusals[0]))

static void
refusal_case(const refusal_t *r, via_t via)
{
    snprintf(where_buf, sizeof(where_buf), "refusal/%s/%s", r->name,
        via == VIA_SEAL ? "seal" : "load");
    where = where_buf;
    fixture_t f;
    fixture(&f, r->text);
    if (r->ops) {
        char got[16];
        ops_of(&f, got);
        const wl_plan_relation_t *rp = &f.plan->strata[0].relations[0];
        uint32_t join = rp->op_count;
        while (join && rp->ops[join - 1].op != WL_PLAN_OP_JOIN) join--;
        CHECK(!strcmp(got, r->ops) && join &&
            rp->ops[join - 1].key_count == r->keys);
    }
    wl_columnar_spill_status_t want = WL_COLUMNAR_SPILL_UNSUPPORTED;
    wl_columnar_spill_status_t raw_want = r->raw_refuses
        ? WL_COLUMNAR_SPILL_UNSUPPORTED : WL_COLUMNAR_SPILL_OK;
    if (via == VIA_SEAL) {
        if (r->pre) fill(&f, r->pre, r->pre_width, 4, true);
        fill(&f, r->cold, r->width, 4, true);
    }
    if (r->pre) cold_input(&f, r->pre, r->pre_width, 4, 0, false, via);
    if (via == VIA_SEAL) {
        CHECK(wl_columnar_session_seal_join_input(f.raw, r->cold, NULL,
            NULL) == raw_want);
        CHECK(wl_columnar_session_seal_join_input(f.s, r->cold, NULL,
            NULL) == want);
    } else {
        CHECK(load(f.raw, r->cold, r->width, 4) == raw_want);
        CHECK(load(f.s, r->cold, r->width, 4) == want);
    }
    /* A refused source stays resident: the STEP returns what it returns in
     * a session that never tried the seal, with the admitted first input
     * cold if there is one, whose scan then runs. */
    hooks_clear();
    int rc = until_done(f.s);
    CHECK((checkpoints > 0) == (r->pre != NULL));
    fixture_t g;
    fixture(&g, r->text);
    if (via == VIA_SEAL) {
        if (r->pre) fill(&g, r->pre, r->pre_width, 4, false);
        fill(&g, r->cold, r->width, 4, false);
    }
    if (r->pre && via == VIA_SEAL)
        CHECK(wl_columnar_session_seal_join_input(g.s, r->pre, NULL,
            NULL) == WL_COLUMNAR_SPILL_OK);
    else if (r->pre)
        CHECK(load(g.s, r->pre, r->pre_width, 4) ==
            WL_COLUMNAR_SPILL_OK);
    int expected = until_done(g.s);
    if (rc != expected)
        fprintf(stderr, "%s: rc %d, unsealed %d\n", where, rc, expected);
    CHECK(rc == expected);
    fixture_destroy(&g);
    fixture_destroy(&f);
}

static void
on_delta(const char *name, const int64_t *v, uint32_t width, int diff,
    void *data)
{
    (void)name; (void)v; (void)width; (void)diff; (void)data;
}

static void
on_tuple(const char *name, const int64_t *v, uint32_t width, void *data)
{
    (void)name; (void)v; (void)width; (void)data;
}

static void
mode_refusals(void)
{
    const qcase_t *c = find_qcase("projection");
    fixture_t f;

    /* A controlled SNAPSHOT that would evaluate, before any STEP and after
     * a STEP refused for its delta callback, evaluates over a cold first
     * input and over a cold right input and delivers what the uncontrolled
     * SNAPSHOT delivers. The STEP then completes and a SNAPSHOT delivers its
     * heads. */
    for (int k = 0; k < 4; k++) {
        const qcase_t *q = find_qcase(k & 1 ? "right_pair" : "projection");
        bool right = k & 1, refused = k & 2;
        where = refused ? (right ? "mode/snapshot_refused_right" :
            "mode/snapshot_refused") : right ? "mode/snapshot_right" :
            "mode/snapshot";
        fixture(&f, case_text(q));
        prepare(&f, q, VIA_SEAL);
        if (refused) {
            wl_session_set_delta_cb(f.s, on_delta, NULL);
            CHECK(wl_session_step(f.s) == ENOTSUP);
            CHECK(wl_session_snapshot(f.s, on_tuple, NULL) == ENOTSUP);
            wl_session_set_delta_cb(f.s, NULL, NULL);
        }
        capture_t a = {0, 0}, b = {0, 0};
        CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b) && b.rows);
        int rc = wl_session_snapshot(f.s, capture_tuple, &a);
        CHECK(!rc && a.rows == b.rows && a.hash == b.hash);
        CHECK(!until_done(f.raw));
        CHECK(!until_done(f.s));
        expect_heads(&f, q);
        snapshot_check(&f);
        fixture_destroy(&f);
    }

    /* After a stopped STEP the SNAPSHOT returns ENOTSUP, from the check
     * that refuses it in a resident controlled session too, and after a
     * reset; the STEP then completes. */
    where = "mode/snapshot_stopped";
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    hooks_clear();
    stop_at = 1;
    stop_mode = 1;
    CHECK(until_done(f.s) == WL_EVALUATION_CONTROL_CANCELLED && stop_hit);
    hooks_clear();
    CHECK(wl_session_snapshot(f.s, on_tuple, NULL) == ENOTSUP);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(wl_session_snapshot(f.s, on_tuple, NULL) == ENOTSUP);
    CHECK(head_rows(f.s, c->head) == 0);
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    snapshot_check(&f);
    fixture_destroy(&f);

    /* While an attempt is parked the SNAPSHOT is busy, as in a resident
     * controlled session; after the attempt completes it delivers. */
    where = "mode/snapshot_parked";
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    int parked = wl_session_step(f.s);
    CHECK(parked == EAGAIN);
    CHECK(wl_session_snapshot(f.s, on_tuple, NULL) == EBUSY);
    for (unsigned i = 0; parked == EAGAIN; i++) {
        CHECK(i < 200000);
        parked = wl_session_step(f.s);
    }
    CHECK(!parked);
    expect_heads(&f, c);
    snapshot_check(&f);
    fixture_destroy(&f);

    /* A delta callback over a cold input is refused uncontrolled as well:
     * the STEP and the SNAPSHOT return ENOTSUP on both sessions. Without
     * one, the uncontrolled SNAPSHOT evaluates before any STEP. */
    where = "mode/callback_both";
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    for (int raw = 0; raw < 2; raw++) {
        wl_session_t *s = raw ? f.raw : f.s;
        wl_session_set_delta_cb(s, on_delta, NULL);
        CHECK(wl_session_step(s) == ENOTSUP);
        CHECK(wl_session_snapshot(s, on_tuple, NULL) == ENOTSUP);
        wl_session_set_delta_cb(s, NULL, NULL);
    }
    capture_t first = {0, 0};
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &first));
    CHECK(first.rows > 0);
    CHECK(!until_done(f.raw));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    snapshot_check(&f);
    fixture_destroy(&f);

    where = "mode/callback_first";
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    wl_session_set_delta_cb(f.s, on_delta, NULL);
    CHECK(wl_session_step(f.s) == ENOTSUP);
    wl_session_set_delta_cb(f.s, NULL, NULL);
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);

    where = "mode/callback_changed";
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    CHECK(!until_done(f.s));
    uint64_t raw = wl_columnar_ops_test_raw_cold_scans;
    wl_session_set_delta_cb(f.s, on_delta, NULL);
    wl_session_set_delta_cb(f.s, NULL, NULL);
    uint64_t before = reserved(&f);
    /* Inputs are frozen after the seal: the STEP completes without an
     * attempt, so the changed callback selects no route. */
    hooks_clear();
    CHECK(!until_done(f.s));
    CHECK(checkpoints == 0);
    CHECK(wl_columnar_ops_test_raw_cold_scans == raw);
    CHECK(reserved(&f) == before);
    expect_heads(&f, c);
    fixture_destroy(&f);
}

/* A callback set on the first EAGAIN return of an attempt is ignored, as in
 * a resident controlled session: with a stop later in the same attempt, the
 * attempt still stops and cleans up; without one it completes, and neither
 * session delivers an event. */
static unsigned delta_events;

static void
count_delta(const char *name, const int64_t *v, uint32_t width, int diff,
    void *data)
{
    (void)name; (void)v; (void)width; (void)diff; (void)data;
    delta_events++;
}

static int
parked_run(wl_session_t *s, bool *parked)
{
    int rc = wl_session_step(s);
    *parked = rc == EAGAIN;
    if (rc == EAGAIN) wl_session_set_delta_cb(s, count_delta, NULL);
    /* The session ignores the call while the attempt is parked. */
    CHECK(!((wl_col_session_t *)s)->delta_cb);
    for (unsigned i = 0; rc == EAGAIN; i++) {
        CHECK(i < 200000);
        rc = wl_session_step(s);
    }
    wl_session_set_delta_cb(s, NULL, NULL);
    return rc;
}

static void
parked_callback(void)
{
    const qcase_t *c = find_qcase("projection");
    where = "mode/parked_callback/stop";
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, VIA_SEAL);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    hooks_clear();
    stop_at = 40;
    stop_mode = 1;
    bool parked = false;
    CHECK(parked_run(f.s, &parked) == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(parked && stop_hit);
    CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
    CHECK(!wl_evaluation_control_reset(f.control));
    hooks_clear();
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    fixture_destroy(&f);

    where = "mode/parked_callback/complete";
    unsigned events[2];
    for (int cold = 0; cold < 2; cold++) {
        fixture(&f, case_text(c));
        if (cold) prepare(&f, c, VIA_SEAL);
        else fill(&f, c->cold, c->width, c->rows, true);
        CHECK(!until_done(f.raw));
        hooks_clear();
        delta_events = 0;
        CHECK(!parked_run(f.s, &parked));
        CHECK(parked && (cold ? checkpoints > 0 : checkpoints == 0));
        events[cold] = delta_events;
        expect_heads(&f, c);
        fixture_destroy(&f);
    }
    if (events[0] != events[1])
        fprintf(stderr, "%s: events resident %u cold %u\n", where,
            events[0], events[1]);
    CHECK(events[0] == 0 && events[1] == 0);
}

/* The cold right input cases (#2301).  They run as four tests, this one and
 * the right_after_filter, right_second and right_second_filter parts below,
 * so that each run stays within its 300-second limit on the MSVC leg; run
 * as one test, the set reached that limit there. */
static void
right_cases(void)
{
    for (size_t i = 0; i < NQCASES; i++) {
        if (!qcases[i].cold_right || qcases[i].twice || qcases[i].both ||
            qcases[i].inl) continue;
        run_qcase(&qcases[i], VIA_SEAL);
        run_qcase(&qcases[i], VIA_LOAD);
    }
    /* Stops in the scan on both routes, and in the JOIN that reads its copy
     * with each stop mode on one route. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("right_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("right_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("right_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("right_few"), VIA_LOAD, 1, 2);
    /* After the JOIN, the REDUCE's checkpoints with each stop mode on one
     * route. */
    stop_case(find_qcase("right_count_few"), VIA_SEAL, 1, 1);
    stop_case(find_qcase("right_count_few"), VIA_LOAD, 2, 1);
    parked_destroy_case(find_qcase("right_pair"));
    parked_join_case(find_qcase("right_pair"), false);
    parked_join_case(find_qcase("right_count"), true);
    /* A cancellation at every checkpoint of a JOIN with two keys that
     * reads the copy, and an allocation that JOIN cannot make. */
    stop_case(find_qcase("right_composite_few"), VIA_LOAD, 1, 2);
    stop_case(find_qcase("right_later_keys_few"), VIA_LOAD, 1, 2);
    join_fault_case(find_qcase("right_composite"));
    join_fault_case(find_qcase("right_later_keys"));
    join_fault_case(find_qcase("right_pair"));
    read_cancel_case(find_qcase("right_pair"));
    read_fault_case(find_qcase("right_pair"));
    denial_case(find_qcase("right_wide"), VIA_SEAL);
    denial_case(find_qcase("right_wide"), VIA_LOAD);
    const char *exact[] = {"right_pair", "right_composite",
                           "right_later_keys", "right_after_filter_join",
                           "right_second_self", "right_second_filter"};
    for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++) {
        uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
        uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
        if (sealed != loaded)
            fprintf(stderr, "exact %s: sealed %llu loaded %llu\n", exact[i],
                (unsigned long long)sealed, (unsigned long long)loaded);
        CHECK(sealed == loaded);
    }
    cold_both_case(true);
    cold_both_case(false);
}

/* The cold right input after the left input's FILTER (#2301). */
static void
right_after_filter_cases(void)
{
    /* After the left input's FILTER: stops in the scan with each mode on
     * both routes, in the JOIN that reads the copy with each mode on one
     * route, and in the REDUCE after it; parks before the scan and in the
     * JOIN or the REDUCE; an allocation the JOIN cannot make, with one and
     * with two keys; a read cancellation, a read fault and the denials. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("right_after_filter_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("right_after_filter_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("right_after_filter_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("right_after_filter_few"), VIA_LOAD, 1, 2);
    stop_case(find_qcase("right_after_filter_count"), VIA_SEAL, 1, 1);
    parked_prefix_case(find_qcase("right_after_filter_join"), false);
    parked_prefix_case(find_qcase("right_after_filter_join"), true);
    parked_join_case(find_qcase("right_after_filter_join"), false);
    parked_join_case(find_qcase("right_after_filter_count"), true);
    join_fault_case(find_qcase("right_after_filter_join"));
    join_fault_case(find_qcase("right_composite_after_filter"));
    read_cancel_case(find_qcase("right_after_filter_join"));
    read_fault_case(find_qcase("right_after_filter_join"));
    denial_case(find_qcase("right_after_filter_wide"), VIA_SEAL);
}

/* The cold right input read by a JOIN after a resident self-JOIN
 * (#2301). */
static void
right_second_cases(void)
{
    /* After a JOIN of the resident input with itself: stops in the scan
     * with each mode on both routes, in either JOIN with each mode on one
     * route, also with two keys; parks before the scan, in the earlier
     * JOIN and in the one that reads the copy; an allocation that either
     * JOIN cannot make, with one and with two keys; a read cancellation, a
     * read fault and the denials on both routes. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("right_second_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("right_second_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("right_second_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("right_second_few"), VIA_LOAD, 1, 2);
    stop_case(find_qcase("right_second_composite_few"), VIA_LOAD, 1, 2);
    parked_destroy_case(find_qcase("right_second_self"));
    parked_prefix_case(find_qcase("right_second_self"), false);
    parked_prefix_case(find_qcase("right_second_self"), true);
    parked_first_join_case(find_qcase("right_second_self"));
    parked_join_case(find_qcase("right_second_self"), false);
    join_fault_case(find_qcase("right_second_self"));
    join_fault_case(find_qcase("right_second_composite"));
    read_cancel_case(find_qcase("right_second_self"));
    read_fault_case(find_qcase("right_second_self"));
    denial_case(find_qcase("right_second_self"), VIA_SEAL);
    denial_case(find_qcase("right_second_self"), VIA_LOAD);
    for (int v = 0; v < 2; v++) {
        via_t via = v ? VIA_LOAD : VIA_SEAL;
        key_type_case(via, 0);
        key_type_case(via, 1);
        second_absent_case(via, "right_second_self");
        second_absent_case(via, "right_second_filter");
    }
}

/* The cold right input with a right filter on a resident JOIN before or
 * after the one that reads it (#2301). */
static void
right_second_filter_cases(void)
{
    /* With a right filter on a resident JOIN before or after the one that
     * reads the cold input: stops in the scan and in either JOIN, parks in
     * the earlier JOIN and in the one that reads the copy, faults, a read
     * cancellation and fault, and the denials on both routes. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("right_second_filter_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("right_second_filter_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("right_second_filter_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("right_second_filter_few"), VIA_LOAD, 1, 2);
    parked_destroy_case(find_qcase("right_second_filter"));
    parked_first_join_case(find_qcase("right_second_filter"));
    parked_join_case(find_qcase("right_second_filter"), false);
    join_fault_case(find_qcase("right_second_filter"));
    join_fault_case(find_qcase("right_second_filter_then_join"));
    read_cancel_case(find_qcase("right_second_filter"));
    read_fault_case(find_qcase("right_second_filter"));
    denial_case(find_qcase("right_second_filter"), VIA_SEAL);
    denial_case(find_qcase("right_second_filter"), VIA_LOAD);
    denial_case(find_qcase("right_second_filter_then_join"), VIA_SEAL);
    cold_both_later_case(true);
    cold_both_later_case(false);
}

/* A cold right input read by two JOINs of the rule or more (#2301). */
static void
twice_cases(void)
{
    for (size_t i = 0; i < NQCASES; i++) {
        if (!qcases[i].twice || qcases[i].both || qcases[i].inl) continue;
        run_qcase(&qcases[i], VIA_SEAL);
        run_qcase(&qcases[i], VIA_LOAD);
    }
    /* Stops in the scan with each mode on both routes, and at every JOIN
     * checkpoint, those of the JOIN that reads the copy again included,
     * with each mode on one route. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("right_twice_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("right_twice_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("right_twice_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("right_twice_few"), VIA_LOAD, 1, 2);
    /* Parks after the scan, in the first JOIN that reads the copy and in a
     * later one; allocation faults in a later one. */
    parked_destroy_case(find_qcase("right_twice"));
    parked_join_case(find_qcase("right_twice"), false);
    parked_later_join_case(find_qcase("right_twice"), 2);
    parked_later_join_case(find_qcase("right_twice_between"), 3);
    parked_later_join_case(find_qcase("right_thrice"), 3);
    join_fault_case(find_qcase("right_twice"));
    join_fault_nth(find_qcase("right_twice"), 2);
    join_fault_nth(find_qcase("right_twice_between"), 3);
    join_fault_nth(find_qcase("right_thrice"), 3);
    join_fault_nth(find_qcase("right_twice_composite"), 2);
    join_fault_nth(find_qcase("right_twice_keys_second"), 2);
    join_fault_nth(find_qcase("right_twice_second"), 3);
    read_cancel_case(find_qcase("right_twice"));
    read_fault_case(find_qcase("right_twice"));
    denial_case(find_qcase("right_twice_second"), VIA_SEAL);
    denial_case(find_qcase("right_twice_second"), VIA_LOAD);
    const char *exact[] = {"right_twice", "right_twice_between"};
    for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++) {
        uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
        uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
        if (sealed != loaded)
            fprintf(stderr, "exact %s: sealed %llu loaded %llu\n", exact[i],
                (unsigned long long)sealed, (unsigned long long)loaded);
        CHECK(sealed == loaded);
    }
    for (int v = 0; v < 2; v++) {
        via_t via = v ? VIA_LOAD : VIA_SEAL;
        key_type_case(via, 2);
        twice_third_case(via, true);
        twice_third_case(via, false);
        twice_absent_case(via, "right_twice", 0);
        twice_absent_case(via, "right_twice_after_filter", 0);
        twice_absent_case(via, "right_thrice", 0);
        twice_absent_case(via, "right_twice_composite", 0);
        twice_absent_case(via, "right_twice_between", ENOTSUP);
        twice_absent_case(via, "right_twice_second", ENOTSUP);
        twice_absent_case(via, "right_second_filter_twice", ENOTSUP);
    }
}

static void
self_stops_and_faults(void)
{
    for (size_t i = 0; i < NQCASES; i++) {
        if (!qcases[i].self || qcases[i].inl) continue;
        run_qcase(&qcases[i], VIA_SEAL);
        run_qcase(&qcases[i], VIA_LOAD);
    }
    /* Over the skewed rows of self_composite, the second key rejects rows
     * that the first alone pairs. */
    where = "self_composite/skew";
    uint32_t both = skewed_rows(SELF3 "out(x,z) :- c(x,y,w), c(y,w,z).\n");
    uint32_t first = skewed_rows(SELF3 "out(x,z) :- c(x,y,w), c(y,v,z).\n");
    CHECK(both > 0 && both < first);
    /* Stops at every checkpoint of both scans with each mode on both
     * routes, at every JOIN checkpoint with each mode on one route, and at
     * every REDUCE checkpoint after the JOIN. */
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("self_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("self_few"), VIA_LOAD, mode, 0);
        stop_case(find_qcase("self_filter_few"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("self_filter_few"), VIA_LOAD, mode, 0);
    }
    stop_case(find_qcase("self_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("self_few"), VIA_LOAD, 1, 2);
    stop_case(find_qcase("self_count_few"), VIA_SEAL, 1, 1);
    /* Parks in the JOIN of the copy, in the REDUCE after it, in a later
     * JOIN of the copy and in one after a resident JOIN, and in that
     * resident JOIN, before the scan of the copy. */
    parked_join_case(find_qcase("self"), false);
    parked_join_case(find_qcase("self_count"), true);
    parked_later_join_case(find_qcase("self_twice"), 2);
    parked_later_join_case(find_qcase("self_between"), 2);
    parked_first_join_case(find_qcase("self_between"));
    /* Allocation faults in the JOIN of the copy, in the resident JOIN
     * before the scan, in a later JOIN and with two keys. */
    join_fault_case(find_qcase("self"));
    join_fault_at(find_qcase("self_between"), true);
    join_fault_nth(find_qcase("self_twice"), 2);
    join_fault_nth(find_qcase("self_between"), 2);
    join_fault_case(find_qcase("self_composite"));
    read_cancel_case(find_qcase("self"));
    read_fault_case(find_qcase("self"));
    read_cancel_right_case(find_qcase("self"));
    read_cancel_right_case(find_qcase("self_twice"));
    read_fault_right_case(find_qcase("self"));
    read_fault_right_case(find_qcase("self_twice"));
}

static void
self_denials_and_parity(void)
{
    denial_case(find_qcase("self"), VIA_SEAL);
    denial_case(find_qcase("self"), VIA_LOAD);
    denial_case(find_qcase("self_filter"), VIA_SEAL);
    denial_case(find_qcase("self_filter"), VIA_LOAD);
    denial_case(find_qcase("self_count"), VIA_SEAL);
    denial_case(find_qcase("self_twice"), VIA_LOAD);
    const char *exact[] = {"self", "self_twice", "self_filter_few",
                           "self_count_few"};
    for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++) {
        uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
        uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
        if (sealed != loaded)
            fprintf(stderr, "exact %s: sealed %llu loaded %llu\n", exact[i],
                (unsigned long long)sealed, (unsigned long long)loaded);
        CHECK(sealed == loaded);
    }
    self_key_type_case(0);
    self_key_type_case(1);
    cold_self_both_case(true);
    cold_self_both_case(false);
}

/* Try both input orders and both transports. Sealing needs resident rows. */
static void
run_both(const qcase_t *c)
{
    for (int order = 0; order < 2; order++)
        for (int lv = 0; lv < 2; lv++)
            for (int v = 0; v < 2; v++) {
                both_left_first = !order;
                both_left_via = lv ? VIA_LOAD : VIA_SEAL;
                if (!c->width && lv) continue;
                if (c->width && !lv && !c->right_rows) continue;
                run_qcase(c, v ? VIA_LOAD : VIA_SEAL);
            }
    both_left_first = true;
    both_left_via = VIA_SEAL;
}

/* Sets the order and the first input's route for the runs that follow. */
static void
both_order(bool left_first, via_t left_via)
{
    both_left_first = left_first;
    both_left_via = left_via;
}

static void
both_cases(int first_order, int end_order)
{
    if (!first_order) {
        for (size_t i = 0; i < NQCASES; i++)
            if (qcases[i].both && !qcases[i].inl) run_both(&qcases[i]);
        /* Over the skewed rows of a, the second key rejects rows that the
         * first alone pairs: with c resident, two keys give fewer rows than
         * the first key alone. */
        where = "both_composite/skew";
        uint32_t n[2];
        static const char *const texts[2] = {
            BOTH_KEYS ".decl out(x:int64,z:int64)\n"
            "out(x,z) :- a(x,y), c(x,y,z).\n",
            BOTH_KEYS ".decl out(x:int64,z:int64)\n"
            "out(x,z) :- a(x,y), c(x,v,z).\n"
        };
        for (int k = 0; k < 2; k++) {
            fixture_t g;
            fixture(&g, texts[k]);
            fill_fan(&g, "a", 2, 20, 0, true, false);
            fill(&g, "c", 3, 20, false);
            CHECK(!until_done(g.s));
            n[k] = head_rows(g.s, "out");
            fixture_destroy(&g);
        }
        CHECK(n[0] > 0 && n[0] < n[1]);
    }
    for (int order = first_order; order < end_order; order++) {
        both_order(!order, VIA_SEAL);
        /* Stops at every checkpoint of both scans with each mode on both
         * routes; at every JOIN checkpoint with each mode on one route,
         * and at every REDUCE checkpoint after the JOIN. */
        for (int mode = 1; mode <= 2; mode++) {
            stop_case(find_qcase("both_few"), VIA_SEAL, mode, 0);
            stop_case(find_qcase("both_few"), VIA_LOAD, mode, 0);
            stop_case(find_qcase("both_filter_few"), VIA_SEAL, mode, 0);
            stop_case(find_qcase("both_filter_few"), VIA_LOAD, mode, 0);
        }
        stop_case(find_qcase("both_few"), VIA_SEAL, 2, 2);
        stop_case(find_qcase("both_twice_few"), VIA_LOAD, 1, 2);
        stop_case(find_qcase("both_count_few"), VIA_SEAL, 1, 1);
        /* Parks in the JOIN of the copy, in the REDUCE after it and in a
         * later JOIN of the copy; allocation faults in those JOINs. */
        parked_join_case(find_qcase("both"), false);
        parked_join_case(find_qcase("both_count"), true);
        parked_later_join_case(find_qcase("both_twice"), 2);
        join_fault_case(find_qcase("both"));
        join_fault_case(find_qcase("both_composite"));
        join_fault_nth(find_qcase("both_twice"), 2);
        /* Spill reads in the scan of the first input and in that of the
         * copy, both loaded. */
        both_order(!order, VIA_LOAD);
        read_cancel_case(find_qcase("both"));
        read_fault_case(find_qcase("both"));
        read_cancel_right_case(find_qcase("both"));
        read_fault_right_case(find_qcase("both"));
        if (!order) {
            read_cancel_right_case(find_qcase("both_twice"));
            read_fault_right_case(find_qcase("both_twice"));
        }
        both_order(!order, VIA_SEAL);
        denial_case(find_qcase("both"), VIA_SEAL);
        denial_case(find_qcase("both_filter"), VIA_LOAD);
        denial_case(find_qcase("both_count"), VIA_SEAL);
        denial_case(find_qcase("both_twice"), VIA_SEAL);
        both_order(!order, VIA_LOAD);
        denial_case(find_qcase("both"), VIA_LOAD);
        /* The same work on both routes, the first input sealed or loaded
         * with the other; sealed when it comes second, as a loaded one
         * would leave the twice case's second input refused. */
        const char *exact[] = {"both", "both_twice", "both_filter_few",
                               "both_count_few"};
        for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++) {
            both_order(!order, VIA_SEAL);
            uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
            both_order(!order, order ? VIA_SEAL : VIA_LOAD);
            uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
            if (sealed != loaded)
                fprintf(stderr, "exact %s: sealed %llu loaded %llu\n",
                    exact[i], (unsigned long long)sealed,
                    (unsigned long long)loaded);
            CHECK(sealed == loaded);
        }
        both_key_type_case(order);
    }
    both_order(true, VIA_SEAL);
    if (end_order == 2) {
        both_late_left_case(VIA_SEAL);
        both_late_left_case(VIA_LOAD);
    }
}

/* The cases of a rule over two cold inputs whose JOINs read them in turns
 * (#2301), run with the argument "turns". */
static void
turns_cases(int order)
{
    {
        /* The cases that read the two inputs in turns: stops at every
         * checkpoint of the scans of the first input and of each copy and
         * at every JOIN checkpoint; a park in, and an allocation that
         * cannot be made by, the JOIN after the last change of input; a
         * drop of a held copy that fails once; a cancellation and a fault
         * at the first spill read of the scan of a later copy; and the
         * governor denials. */
        both_order(!order, VIA_SEAL);
        for (int mode = 1; mode <= 2; mode++) {
            stop_case(find_qcase("both_other_then_self_few"), VIA_SEAL,
                mode, 0);
            stop_case(find_qcase("both_other_then_self_few"), VIA_LOAD,
                mode, 0);
            stop_case(find_qcase("both_alternate_few"), VIA_SEAL, mode, 0);
        }
        stop_case(find_qcase("both_other_then_self_few"), VIA_SEAL, 2, 2);
        stop_case(find_qcase("both_alternate_few"), VIA_SEAL, 1, 2);
        parked_later_join_case(find_qcase("both_other_then_self"), 2);
        parked_later_join_case(find_qcase("both_self_then_other"), 2);
        parked_later_join_case(find_qcase("both_alternate"), 3);
        join_fault_nth(find_qcase("both_other_then_self"), 2);
        join_fault_nth(find_qcase("both_alternate"), 3);
        for (int n = 0; n < 3; n++) {
            if (n < 2) drop_fault_case(find_qcase("both_other_then_self"), n);
            drop_fault_case(find_qcase("both_alternate"), n);
        }
        both_order(!order, VIA_LOAD);
        right_latch = 2;
        read_cancel_right_case(find_qcase("both_other_then_self"));
        read_fault_right_case(find_qcase("both_other_then_self"));
        read_cancel_right_case(find_qcase("both_self_then_other"));
        read_fault_right_case(find_qcase("both_self_then_other"));
        right_latch = 3;
        if (!order) {
            read_cancel_right_case(find_qcase("both_alternate"));
            read_fault_right_case(find_qcase("both_alternate"));
        }
        right_latch = 1;
        both_order(!order, VIA_SEAL);
        denial_case(find_qcase("both_other_then_self"), VIA_SEAL);
        denial_case(find_qcase("both_alternate"), VIA_SEAL);
        both_order(!order, VIA_LOAD);
        denial_case(find_qcase("both_other_then_self"), VIA_LOAD);
        const char *exact[] = {"both_other_then_self", "both_alternate"};
        for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++) {
            both_order(!order, VIA_SEAL);
            uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
            both_order(!order, order ? VIA_SEAL : VIA_LOAD);
            uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
            CHECK(sealed == loaded);
        }
    }
    both_order(true, VIA_SEAL);
}

/* A controlled SNAPSHOT of a completed STEP over cold inputs (#2301), run
 * with the argument "snapshot". */
static unsigned snapshot_stop_phase, snapshot_hits;

static void
snapshot_stop(wl_evaluation_control_t *control, unsigned phase, size_t index)
{
    (void)index;
    if (phase != snapshot_stop_phase || snapshot_hits++) return;
    wl_evaluation_control_request_cancel(control);
}

/* Each stop, denial or busy writer ends the SNAPSHOT with its code, having
 * delivered no row and left the registry and every reservation as they
 * were; the retry delivers what the uncontrolled SNAPSHOT delivers. A limit
 * one unit below the work of a SNAPSHOT stops it, and that work admits it. */
static void
snapshot_stops(const qcase_t *c, via_t via)
{
    set_where(c, via, "snapshot");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, via);
    CHECK(!until_done(f.raw));
    CHECK(!until_done(f.s));
    expect_heads(&f, c);
    capture_t want = {0, 0}, got = {0, 0};
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &want));
    CHECK(want.rows > 0);
    wl_col_session_t *col = (wl_col_session_t *)f.s;
    col_rel_t **registry = col->rels;
    uint32_t count = col->nrels;
    uint64_t before = reserved(&f);
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(f.governor);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
    CHECK(!wl_evaluation_control_report(f.control, &report));
    uint64_t work = report.consumed;
    CHECK(work > 1 && got.rows == want.rows && got.hash == want.hash);
    for (unsigned mode = 0; mode < 11; mode++) {
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_evaluation_control_configure(f.control,
            mode == 0 ? 1 : mode == 1 ? work - 1 : 0));
        snapshot_stop_phase = mode >= 2 && mode <= 6 ? mode - 1 : 0;
        snapshot_hits = 0;
        wl_columnar_session_test_snapshot_checkpoint = snapshot_stop;
        wl_columnar_session_test_snapshot_allocation =
            mode == 7 ? 0 : mode == 8 ? 1 : -1;
        wl_columnar_source_access_writer_t writer = {0};
        if (mode == 9) {
            const col_rel_t *out = session_find_rel(col, c->head);
            CHECK(out && !col_rel_source_writer_acquire(out, &writer));
        }
        wl_columnar_memory_reservation_t pressure;
        wl_columnar_memory_reservation_init(&pressure);
        if (mode == 10)
            CHECK(wl_columnar_memory_reserve_checked(g,
                g->budget_bytes - reserved(&f), &pressure) ==
                WL_COLUMNAR_MEMORY_ADMISSION_OK);
        int code = mode < 2 ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : mode < 7 ? WL_EVALUATION_CONTROL_CANCELLED
            : mode < 9 ? ENOMEM : mode == 9 ? EBUSY : ENOSPC;
        got = (capture_t){0, 0};
        int rc = wl_session_snapshot(f.s, capture_tuple, &got);
        if (rc != code)
            fprintf(stderr, "%s: mode %u rc %d, want %d\n", where, mode, rc,
                code);
        CHECK(rc == code);
        CHECK(!got.rows && col->rels == registry && col->nrels == count &&
            !col->cleanup_pending &&
            !wl_evaluation_control_active_attempt_id(f.control));
        CHECK(!wl_evaluation_control_report(f.control, &report));
        CHECK(report.result == rc && !report.cleanup_status);
        CHECK(mode < 2 || mode > 6 || snapshot_hits == 1);
        if (mode == 9)
            CHECK(!wl_columnar_source_access_writer_release(&writer));
        if (mode == 10) CHECK(wl_columnar_memory_rollback(&pressure));
        CHECK(reserved(&f) == before);
        wl_columnar_session_test_snapshot_checkpoint = NULL;
        wl_columnar_session_test_snapshot_allocation = -1;
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_evaluation_control_configure(f.control, 0));
        got = (capture_t){0, 0};
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
        CHECK(got.rows == want.rows && got.hash == want.hash);
        CHECK(reserved(&f) == before);
    }
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!wl_evaluation_control_configure(f.control, work));
    got = (capture_t){0, 0};
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
    CHECK(got.rows == want.rows && got.hash == want.hash);
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!wl_evaluation_control_configure(f.control, 0));
    snapshot_check(&f);
    fixture_destroy(&f);
}

static void
snapshot_cases(void)
{
    static const char *const names[] = {
        "projection", "pair_join", "count_join", "right_pair", "right_twice",
        "self", "both"
    };
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
        const qcase_t *c = find_qcase(names[i]);
        for (int v = 0; v < 2; v++)
            for (int order = 0; order < (c->both ? 2 : 1); order++) {
                both_order(!order, v ? VIA_LOAD : VIA_SEAL);
                snapshot_stops(c, v ? VIA_LOAD : VIA_SEAL);
            }
    }
    both_order(true, VIA_SEAL);
}

/* An evaluating controlled SNAPSHOT over cold inputs (#2301), run with the
 * arguments that begin with "evaluating". */
extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);

static uint64_t tx_checkpoints, tx_stop_at, tx_bound;
static uint64_t tx_done_id, tx_done_samples;
/* The stop at checkpoint tx_stop_at: 0 or 1 cancels, 2 the work limit. */
static int tx_stop_mode;
static bool tx_stop_hit;
/* 8 evaluates the second head, 11 stages both results for publication. */
extern bool wl_columnar_session_test_fail_seed_arena_allocation;
static unsigned downstream_phase, downstream_skip;
static unsigned recursive_round;

/* With a bound set, a SNAPSHOT that passes more checkpoints of the observed
 * transaction than the bound fails the test rather than running until the
 * timeout, as a cancelled SNAPSHOT that kept driving its child did. */
static void
tx_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint32_t index, const wl_columnar_eval_private_bindings_t *bindings)
{
    if (phase == 17) { /* WL_SESSION_OBSERVED_DONE */
        tx_done_id = wl_evaluation_control_active_attempt_id(control);
        tx_done_samples = wl_evaluation_control_test_watched_held_samples();
    }
    /* Recursive child checkpoint reports the active zero-based round. */
    if (phase == 24) recursive_round = index;
    if (++tx_checkpoints == tx_stop_at ||
        (downstream_phase && !tx_stop_hit && phase == downstream_phase &&
        (phase != 8 || (index == 1 && bindings)))) {
        if (downstream_skip){
            downstream_skip--; return;
        }
        tx_stop_hit = true;
        if (downstream_phase == 84){
            wl_columnar_session_test_fail_seed_arena_allocation = true;
            return;
        }
        if (tx_stop_mode == 2)
            CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
                WL_EVALUATION_CONTROL_WORK_LIMIT);
        else
            wl_evaluation_control_request_cancel(control);
    }
    if (tx_bound && tx_checkpoints > tx_bound) {
        fprintf(stderr, "%s: livelock bound %llu passed\n", where,
            (unsigned long long)tx_bound);
        abort();
    }
}

typedef enum {
    EV_SCAN, EV_REDUCE, EV_JOIN, /* stop_child's values */
    EV_TX, EV_ALLOCATION, EV_DENIAL
} ev_stop_t;

/* One evaluating SNAPSHOT of a fresh fixture, stopped at checkpoint `at` of
 * the kind, cancelled (mode 1) or at the work limit (mode 2), failed at
 * allocation `at`, or denied with `at` bytes of room. Before the
 * publication it delivers no row, leaves the registry and every
 * reservation as they were and the STEP busy; after it, it delivers the
 * rows. Either way the retry after a reset delivers what the uncontrolled
 * SNAPSHOT delivers and the STEP then completes. Returns the rc and
 * whether rows were delivered. */
static int
evaluating_stop(const qcase_t *c, via_t via, ev_stop_t kind, uint64_t at,
    int mode, const capture_t *want, bool *delivered)
{
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, via);
    wl_col_session_t *col = (wl_col_session_t *)f.s;
    col_rel_t **registry = col->rels;
    uint32_t count = col->nrels;
    uint64_t before = reserved(&f);
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(f.governor);
    wl_columnar_memory_reservation_t pressure;
    wl_columnar_memory_reservation_init(&pressure);
    if (kind == EV_DENIAL)
        CHECK(wl_columnar_memory_reserve_checked(g,
            g->budget_bytes - before - at, &pressure) ==
            WL_COLUMNAR_MEMORY_ADMISSION_OK);
    hooks_clear();
    if (kind <= EV_JOIN) {
        stop_at = at;
        stop_mode = mode;
        stop_child = (int)kind;
    }
    tx_checkpoints = 0;
    tx_stop_at = kind == EV_TX ? at : 0;
    wl_columnar_session_test_snapshot_allocation =
        kind == EV_ALLOCATION ? (int)at : -1;
    capture_t got = {0, 0};
    int rc = wl_session_snapshot(f.s, capture_tuple, &got);
    bool hit = kind > EV_JOIN || stop_hit;
    stop_child = 0;
    tx_stop_at = 0;
    wl_columnar_session_test_snapshot_allocation = -1;
    if (kind == EV_DENIAL) CHECK(wl_columnar_memory_rollback(&pressure));
    int code = kind == EV_ALLOCATION ? ENOMEM : kind == EV_DENIAL ? ENOSPC
        : mode == 2 ? WL_EVALUATION_CONTROL_WORK_LIMIT
        : WL_EVALUATION_CONTROL_CANCELLED;
    *delivered = got.rows > 0;
    if (rc && rc != code)
        fprintf(stderr, "%s: stop %d at %llu mode %d rc %d, want %d\n",
            where, (int)kind, (unsigned long long)at, mode, rc, code);
    CHECK(hit && (!rc || rc == code));
    if (got.rows) {
        CHECK(got.rows == want->rows && got.hash == want->hash);
    } else {
        CHECK(rc == code);
        CHECK(col->rels == registry && col->nrels == count &&
            !col->cleanup_pending &&
            !wl_evaluation_control_active_attempt_id(f.control));
        CHECK(head_rows(f.s, c->head) == 0 && reserved(&f) == before);
        CHECK(wl_session_step(f.s) == EBUSY);
    }
    CHECK(!wl_evaluation_control_reset(f.control));
    hooks_clear();
    if (!rc) {
        CHECK(!until_done(f.s));
    } else {
        got = (capture_t){0, 0};
        tx_checkpoints = 0;
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
        CHECK(got.rows == want->rows && got.hash == want->hash);
        CHECK(!until_done(f.s));
    }
    CHECK(!until_done(f.raw));
    expect_heads(&f, c);
    snapshot_check(&f);
    fixture_destroy(&f);
    return rc;
}

/* With `children`, every cold scan, REDUCE and JOIN checkpoint, cancelled
 * and at the work limit; every observed-transaction checkpoint cancelled,
 * or every `stride`th; both snapshot allocations; and a denial with room
 * growing by 256 bytes until the SNAPSHOT succeeds. */
static void
evaluating_case(const qcase_t *c, via_t via, uint64_t stride, bool children,
    bool session_stops)
{
    set_where(c, via, "evaluating");
    fixture_t f;
    fixture(&f, case_text(c));
    prepare(&f, c, via);
    capture_t want = {0, 0}, got = {0, 0};
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &want) && want.rows);
    hooks_clear();
    tx_checkpoints = 0;
    tx_bound = 0;
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
    CHECK(got.rows == want.rows && got.hash == want.hash);
    const uint64_t counts[4] = {
        checkpoints, reduce_checkpoints, join_checkpoints, tx_checkpoints
    };
    CHECK(counts[EV_SCAN] > 0 && counts[EV_TX] > 0);
    tx_bound = 2 * counts[EV_TX] + 4096;
    CHECK(!strchr(c->ops, 'R') == !counts[EV_REDUCE]);
    CHECK(!strchr(c->ops, 'J') == !counts[EV_JOIN]);
    fixture_destroy(&f);
    bool delivered;
    for (int kind = EV_SCAN; children && kind <= EV_JOIN; kind++)
        for (int mode = 1; mode <= 2; mode++)
            for (uint64_t at = 1; at <= counts[kind]; at++) {
                CHECK(evaluating_stop(c, via, (ev_stop_t)kind, at, mode,
                    &want, &delivered) && !delivered);
            }
    if (!session_stops) {
        tx_bound = 0;
        return;
    }
    /* Stops after the publication deliver the rows; none comes before a
     * stop that delivers none. */
    uint64_t before = 0, after = 0;
    for (uint64_t at = 1; at <= counts[EV_TX]; at += stride) {
        int rc = evaluating_stop(c, via, EV_TX, at, 1, &want, &delivered);
        CHECK(!delivered ? !after && rc : true);
        before += !delivered;
        after += delivered;
    }
    CHECK(before > 0 && after > 0);
    for (uint64_t at = 0; at < 2; at++)
        CHECK(evaluating_stop(c, via, EV_ALLOCATION, at, 0, &want,
            &delivered) == ENOMEM);
    uint64_t denials = 0;
    for (uint64_t room = 0;; room += 256) {
        CHECK(room < (UINT64_C(1) << 22));
        if (!evaluating_stop(c, via, EV_DENIAL, room, 0, &want, &delivered))
            break;
        CHECK(!delivered);
        denials++;
    }
    CHECK(denials > 0);
    tx_bound = 0;
}

/* One run per argument "evaluating<run>". The sealed inputs take every
 * sweep, a JOIN after a FILTER and a SUM every seventh checkpoint of the
 * observed transaction; the loaded inputs every seventh, with no stop at a
 * checkpoint of the cold scan, the REDUCE or the JOIN. Over two cold inputs
 * the first is sealed or loaded with the other, before it or after it. */
static void
evaluating_cases(const char *run, int argc, const char *part)
{
    static const struct {
        const char *run, *name;
        uint64_t stride;
        int order; /* -1, or 1 when the first cold input is sealed first */
        int vias; /* 0 both routes, or 1 sealed only, 2 loaded only */
    } cases[] = {
        {"", "projection", 1, -1}, {"", "sum_filtered", 7, -1},
        {"", "filter_join", 7, -1}, {"_join", "pair_join", 1, -1},
        {"_count", "count_join", 1, -1}, {"_right", "right_pair", 1, -1},
        {"_twice", "right_twice", 1, -1}, {"_self", "self", 1, -1},
        {"_both", "both", 1, 1}, {"_both_last", "both", 1, 0},
        {"_other_self", "both_other_then_self_few", 1, 1, 0},
        {"_other_self_last", "both_other_then_self_few", 1, 0, 0},
        {"_alternate", "both_alternate_few", 1, 1, 0},
        {"_alternate_last", "both_alternate_few", 1, 0, 1}
    };
    bool children_only = !strcmp(run, "_twice_children")
        || !strcmp(run, "_alternate_children");
    bool session_only = !strcmp(run, "_twice_session")
        || !strcmp(run, "_alternate_session");
    if (children_only || session_only) {
        CHECK(argc == 2);
        run = !strncmp(run, "_twice_", 7) ? "_twice" : "_alternate";
    }
    if (part) {
        CHECK(argc == 3 && (!strcmp(run, "_count") || !strcmp(run, "_self")
            || !strcmp(run, "_both_last") || !strcmp(run, "_alternate_last")));
        children_only = !strcmp(part, "children");
        session_only = !strcmp(part, "session");
        CHECK(children_only || session_only);
    }
    size_t ran = 0;
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (strcmp(cases[i].run, run)) continue;
        const qcase_t *c = find_qcase(cases[i].name);
        for (int v = 0; v < 2; v++) {
            via_t via = v ? VIA_LOAD : VIA_SEAL;
            if (cases[i].vias && cases[i].vias != v + 1) continue;
            if (children_only && via == VIA_LOAD) continue;
            if (cases[i].order >= 0) both_order(cases[i].order, via);
            evaluating_case(c, via, v ? 7 : cases[i].stride,
                via == VIA_SEAL && !session_only, !children_only);
        }
        both_order(true, VIA_SEAL);
        ran++;
    }
    CHECK(ran > 0);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

/* ---- programs ------------------------------------------------------------ */

/* The programs that the sixth bundle refused under control and that a
 * controlled STEP now runs (#2301): a third input, a registry larger than
 * three relations and the two-EDB single-rule seed shape. Every input is
 * generated as fill() generates it, PROG_ROWS rows; `cold` and, if set,
 * `cold2` are sealed or loaded, in that order or the other, and the inputs
 * in `resident` stay resident. */
#define PROG_ROWS 20u

typedef struct {
    const char *name, *text;
    const char *cold, *cold2;
    uint32_t width, width2;
    const char *resident[2];
    uint32_t resident_width[2];
    bool side;    /* Make the side compound pair/2 in both sessions. */
    bool general; /* Its first STEP takes the general observed
                   * transaction. */
    uint32_t join_stride; /* Stop at every this many JOIN checkpoints; 0
                           * for a program with no JOIN. */
    uint32_t scan_stride; /* Stop at every this many cold scan
                           * checkpoints; 0 for every one. */
} prog_t;

static const prog_t progs[] = {
    {"right_second_join", ".decl a(x:int64,y:int64)\n"
     ".decl r(y:int64,w:int64)\n.decl c(w:int64,z:int64)\n"
     ".decl out(x:int64,z:int64)\n"
     "out(x,z) :- a(x,y), r(y,w), c(w,z).\n", "c", NULL, 2, 0, {"a", "r"},
     {2, 2}, false, false, 3},
    {"self_third_input", ".decl c(x:int64,y:int64)\n"
     ".decl a(y:int64,z:int64)\n.decl b(z:int64,w:int64)\n"
     ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- c(x,y), a(y,z), b(z,w), c(w,u).\n", "c", NULL, 2, 0,
     {"a", "b"}, {2, 2}, false, false, 3},
    {"registry", ".decl c(x:int64,y:int64)\n.decl r(x:int64)\n"
     ".decl out(y:int64,x:int64)\n.decl out2(x:int64)\n"
     "out(y,x) :- c(x,y), x > 1.\nout2(x) :- r(x).\n", "c", NULL, 2, 0,
     {"r", NULL}, {1, 0}, false, false, 0},
    {"registry_join", ".decl c(x:int64,y:int64)\n"
     ".decl r(y:int64,z:int64)\n.decl q(x:int64)\n"
     ".decl out(x:int64,z:int64)\n.decl out2(x:int64)\n"
     "out(x,z) :- c(x,y), r(y,z).\nout2(x) :- q(x).\n", "c", NULL, 2, 0,
     {"r", "q"}, {2, 1}, false, false, 1},
    {"registry_side", ".decl c(x:int64,y:int64)\n"
     ".decl e(i:int64,h:pair/2 side)\n"
     ".decl out(y:int64,x:int64)\n"
     "out(y,x) :- c(x,y), x > 1, x < 90.\n", "c", NULL, 2, 0, {NULL, NULL},
     {0, 0}, false, false, 0},
    {"registry_side_compound", ".decl c(x:int64,y:int64)\n"
     ".decl e(i:int64,h:pair/2 side)\n"
     ".decl out(y:int64,x:int64)\n"
     "out(y,x) :- c(x,y), x > 1, x < 90.\n", "c", NULL, 2, 0, {NULL, NULL},
     {0, 0}, true, false, 0},
    {"both_third_after", ".decl a(x:int64,y:int64)\n"
     ".decl c(y:int64,z:int64)\n.decl r(z:int64,w:int64)\n"
     ".decl out(x:int64,w:int64)\n"
     "out(x,w) :- a(x,y), c(y,z), r(z,w).\n", "a", "c", 2, 2, {"r", NULL},
     {2, 0}, false, false, 3, 2},
    {"both_third_mid", ".decl a(x:int64,y:int64)\n"
     ".decl r(y:int64,z:int64)\n.decl c(z:int64,u:int64)\n"
     ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), r(y,z), c(z,u).\n", "a", "c", 2, 2, {"r", NULL},
     {2, 0}, false, false, 3, 2},
    {"right_two_cold", ".decl a(x:int64,y:int64)\n"
     ".decl d(y:int64,z:int64)\n.decl c(z:int64,u:int64)\n"
     ".decl out(x:int64,u:int64)\n"
     "out(x,u) :- a(x,y), d(y,z), c(z,u).\n", "d", "c", 2, 2, {"a", NULL},
     {2, 0}, false, false, 3, 2},
    {"seed_shape", ".decl c(x:int64,y:int64)\n.decl d(x:int64)\n"
     ".decl out(y:int64,x:int64)\nout(y,x) :- c(x,y), x > 1.\n", "c", NULL,
     2, 0, {"d", NULL}, {1, 0}, false, true, 0},
};

static const prog_t *
find_prog(const char *name)
{
    for (size_t i = 0; i < sizeof(progs) / sizeof(progs[0]); i++)
        if (!strcmp(progs[i].name, name)) return &progs[i];
    CHECK(false);
    return NULL;
}

static void
prog_where(const prog_t *p, via_t via, bool swap, const char *what)
{
    snprintf(where_buf, sizeof(where_buf), "prog/%s/%s%s/%s", p->name,
        via == VIA_SEAL ? "seal" : "load", swap ? "/swap" : "", what);
    where = where_buf;
}

/* With `resident` the cold inputs are filled and stay resident too. */
static void
prog_prepare(fixture_t *f, const prog_t *p, via_t via, bool swap,
    bool resident)
{
    if (p->side) {
        wirelog_compound_arg_t args[2] = {
            {WIRELOG_TYPE_INT64, 1}, {WIRELOG_TYPE_INT64, 2}
        };
        uint64_t h;
        CHECK(!wl_session_make_compound(f->s, "pair", 2, args, &h));
        CHECK(!wl_session_make_compound(f->raw, "pair", 2, args, &h));
    }
    for (int i = 0; i < 2; i++)
        if (p->resident[i])
            fill(f, p->resident[i], p->resident_width[i], PROG_ROWS, true);
    if (via == VIA_SEAL || resident) {
        fill(f, p->cold, p->width, PROG_ROWS, true);
        if (p->cold2) fill(f, p->cold2, p->width2, PROG_ROWS, true);
    }
    if (!resident) {
        const char *first = swap && p->cold2 ? p->cold2 : p->cold;
        const char *second = swap && p->cold2 ? p->cold : p->cold2;
        uint32_t w1 = swap && p->cold2 ? p->width2 : p->width;
        uint32_t w2 = swap && p->cold2 ? p->width : p->width2;
        cold_input(f, first, w1, PROG_ROWS, 0, false, via);
        if (second) cold_input(f, second, w2, PROG_ROWS, 0, false, via);
    }
    registry_hash(f);
}

static uint64_t
prog_head_rows(fixture_t *f)
{
    uint64_t heads = 0;
    for (uint32_t si = 0; si < f->plan->stratum_count; si++)
        for (uint32_t ri = 0; ri < f->plan->strata[si].relation_count; ri++)
            heads += head_rows(f->s, f->plan->strata[si].relations[ri].name);
    return heads;
}

/* Each unchanged JOIN STEP after Snapshot owns a fresh zero-work Original.
 * Verify the cold DONE checkpoint inside that same observed attempt. */
static void
prog_quiet_join(fixture_t *f)
{
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f->control, &report));
    uint64_t previous = report.attempt_id;
    /* Private BANKs also sample on this thread and may reuse this ID. */
    wl_evaluation_control_test_watch_held(f->control, previous + 1);
    tx_done_id = 0;
    CHECK(!until_done(f->s));
    CHECK(tx_done_id == previous + 1 && tx_done_samples == 6);
    CHECK(wl_evaluation_control_test_watched_held_samples() == 14);
    wl_evaluation_control_test_watch_held(NULL, 0);
    CHECK(!wl_evaluation_control_active_attempt_id(f->control));
    CHECK(!wl_evaluation_control_report(f->control, &report));
    CHECK(report.attempt_id == tx_done_id && !report.result &&
        !report.consumed);
}

/* Two failed evaluating snapshots share one session. Full pressure targets
 * admission, while the other attempt must reach JOIN after a cold scan. */
static void
prog_snapshot_recovery(via_t via, int mode, bool deny_first)
{
    const prog_t *p = find_prog("registry_join");
    prog_where(p, via, false, deny_first ? "deny_first" : "stop_first");
    fixture_t f;
    fixture(&f, p->text);
    prog_prepare(&f, p, via, false, false);
    wl_col_session_t *col = (wl_col_session_t *)f.s;
    col_rel_t **registry = col->rels;
    uint32_t count = col->nrels;
    uint64_t before = reserved(&f);
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(f.governor);
    for (unsigned i = 0; i < 2; i++) {
        bool deny = (i == 0) == deny_first;
        hooks_clear();
        tx_checkpoints = 0;
        wl_columnar_memory_reservation_t pressure;
        if (deny) {
            wl_columnar_memory_reservation_init(&pressure);
            CHECK(wl_columnar_memory_reserve_checked(g,
                g->budget_bytes - before, &pressure) ==
                WL_COLUMNAR_MEMORY_ADMISSION_OK);
        } else {
            stop_at = 1;
            stop_child = EV_JOIN;
            stop_mode = mode;
        }
        capture_t failed = {0, 0};
        int rc = wl_session_snapshot(f.s, capture_tuple, &failed);
        stop_child = 0;
        if (deny) {
            CHECK(wl_columnar_memory_rollback(&pressure));
            CHECK(rc == ENOSPC && !join_checkpoints);
        } else {
            CHECK(checkpoints && stop_hit);
            CHECK(rc == (mode == 1 ? WL_EVALUATION_CONTROL_CANCELLED
                    : WL_EVALUATION_CONTROL_WORK_LIMIT));
        }
        CHECK(wl_session_budget_denied(f.s) == deny);
        CHECK(!failed.rows && col->rels == registry && col->nrels == count);
        for (unsigned j = 0; j < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; j++)
            CHECK(col->cleanup_receipts[j].state ==
                WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE);
        CHECK(!col->cleanup_pending &&
            !wl_evaluation_control_active_attempt_id(f.control));
        CHECK(!head_rows(f.s, "out") && !head_rows(f.s, "out2"));
        CHECK(reserved(&f) == before);
        CHECK(wl_session_step(f.s) == EBUSY);
        CHECK(!wl_evaluation_control_reset(f.control));
    }
    hooks_clear();
    tx_checkpoints = 0;
    capture_t got = {0, 0}, want = {0, 0};
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
    CHECK(checkpoints && join_checkpoints && tx_checkpoints);
    CHECK(!wl_session_budget_denied(f.s));
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &want));
    CHECK(got.rows && got.rows == want.rows && got.hash == want.hash);
    CHECK(head_rows(f.s, "out") && head_rows(f.s, "out2"));
    const qcase_t heads = {.head = "out", .head2 = "out2"};
    expect_heads(&f, &heads);
    hooks_clear();
    tx_checkpoints = 0;
    prog_quiet_join(&f);
    CHECK(!checkpoints && !join_checkpoints && tx_checkpoints == 1);
    expect_heads(&f, &heads);
    fixture_destroy(&f);
}

/* A STEP, or a SNAPSHOT before it, equals the uncontrolled one. The first
 * STEP takes the route the program names and the SNAPSHOT reads the heads. After
 * a SNAPSHOT before any STEP, each later STEP passes one checkpoint of the
 * observed transaction for the cold bindings and no cold scan, JOIN or
 * REDUCE checkpoint. Check the first and second STEP independently. */
static void
prog_parity(const prog_t *p, via_t via, bool swap, bool snapshot_first)
{
    prog_where(p, via, swap, snapshot_first ? "snapshot_first" : "run");
    fixture_t f;
    fixture(&f, p->text);
    prog_prepare(&f, p, via, swap, false);
    hooks_clear();
    tx_checkpoints = 0;
    if (snapshot_first) {
        capture_t a = {0, 0}, b = {0, 0};
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &a));
        CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b));
        CHECK(checkpoints > 0 && tx_checkpoints > 0);
        CHECK(a.rows && a.rows == b.rows && a.hash == b.hash);
        hooks_clear();
        tx_checkpoints = 0;
    }
    if (snapshot_first && p->join_stride) prog_quiet_join(&f);
    else CHECK(!until_done(f.s));
    if (snapshot_first) {
        CHECK(!checkpoints && !join_checkpoints && !reduce_checkpoints &&
            tx_checkpoints == 1);
    } else {
        if (checkpoints == 0 || p->general != (tx_checkpoints > 0))
            fprintf(stderr, "%s: cold %llu tx %llu\n", where,
                (unsigned long long)checkpoints,
                (unsigned long long)tx_checkpoints);
        CHECK(checkpoints > 0 && p->general == (tx_checkpoints > 0));
    }
    CHECK(!until_done(f.raw));
    hooks_clear();
    tx_checkpoints = 0;
    if (snapshot_first && p->join_stride) prog_quiet_join(&f);
    else CHECK(!until_done(f.s));
    if (checkpoints || join_checkpoints || reduce_checkpoints ||
        tx_checkpoints != (snapshot_first ? 1u : 0u))
        fprintf(stderr, "%s: second STEP cold %llu join %llu reduce %llu "
            "tx %llu\n", where, (unsigned long long)checkpoints,
            (unsigned long long)join_checkpoints,
            (unsigned long long)reduce_checkpoints,
            (unsigned long long)tx_checkpoints);
    CHECK(!checkpoints && !join_checkpoints && !reduce_checkpoints &&
        tx_checkpoints == (snapshot_first ? 1u : 0u));
    snapshot_check(&f);
    fixture_destroy(&f);
}

/* The checkpoints of a clean STEP of the kind: EV_SCAN, EV_JOIN or EV_TX. */
static uint64_t
prog_count(const prog_t *p, via_t via, bool swap, ev_stop_t kind,
    bool resident, uint64_t *final)
{
    fixture_t f;
    fixture(&f, p->text);
    prog_prepare(&f, p, via, swap, resident);
    CHECK(!until_done(f.raw));
    hooks_clear();
    tx_checkpoints = 0;
    CHECK(!until_done(f.s));
    /* Reading the heads builds the session's name hash; read them before
     * measuring, as the stops do. */
    (void)prog_head_rows(&f);
    if (final) *final = reserved(&f);
    uint64_t n = kind == EV_SCAN ? checkpoints : kind == EV_JOIN ?
        join_checkpoints : tx_checkpoints;
    fixture_destroy(&f);
    return n;
}

/* Bytes still reserved after a work-limit stop at a checkpoint of the
 * observed transaction, beyond those before the STEP, with or without the
 * cold inputs; each distinct amount once. */
#define PROG_RETAINED 64
static uint64_t retained[2][PROG_RETAINED];
static unsigned nretained[2];

static void
prog_retained(int resident, uint64_t bytes)
{
    for (unsigned i = 0; i < nretained[resident]; i++)
        if (retained[resident][i] == bytes) return;
    CHECK(nretained[resident] < PROG_RETAINED);
    retained[resident][nretained[resident]++] = bytes;
}

/* Stops at every checkpoint of the kind, or every `stride`th, cancelled
 * (mode 1) or at the work limit (2), each in a fresh fixture. The STEP
 * returns the stop's code. On the plain route, or cancelled before the
 * publication, it leaves no head row and every reservation as it was; at
 * the work limit on the general route it may hold bytes until the retry,
 * which `resident` collects. After a reset the STEP completes, the heads
 * equal the uncontrolled heads and every reservation equals a clean
 * STEP's. */
static void
prog_stops(const prog_t *p, via_t via, bool swap, ev_stop_t kind, int mode,
    uint64_t stride, bool resident)
{
    static const char *names[3][2] = {
        {"cancel", "work"}, {"join_cancel", "join_work"},
        {"tx_cancel", "tx_work"}
    };
    int slot = kind == EV_SCAN ? 0 : kind == EV_JOIN ? 1 : 2;
    prog_where(p, via, swap, names[slot][mode - 1]);
    if (resident) {
        snprintf(where_buf + strlen(where_buf),
            sizeof(where_buf) - strlen(where_buf), "/resident");
    }
    uint64_t final = 0;
    uint64_t n = prog_count(p, via, swap, kind, resident, &final);
    CHECK(n > 0);
    int code = mode == 1 ? WL_EVALUATION_CONTROL_CANCELLED
        : WL_EVALUATION_CONTROL_WORK_LIMIT;
    for (uint64_t k = 1; k <= n; k += stride) {
        fixture_t f;
        fixture(&f, p->text);
        prog_prepare(&f, p, via, swap, resident);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        hooks_clear();
        tx_checkpoints = 0;
        tx_stop_hit = false;
        if (kind == EV_TX) {
            tx_stop_at = k;
            tx_stop_mode = mode;
        } else {
            stop_at = k;
            stop_mode = mode;
            stop_child = kind == EV_JOIN ? 2 : 0;
        }
        tx_bound = 0;
        int rc = until_done(f.s);
        stop_child = 0;
        tx_stop_at = 0;
        tx_stop_mode = 0;
        CHECK(kind == EV_TX ? tx_stop_hit : stop_hit);
        uint64_t now = reserved(&f);
        uint64_t heads = prog_head_rows(&f);
        /* On the general route a cancellation after the publication may
         * let the STEP complete. */
        bool done = !rc && p->general && mode == 1 && heads;
        if (rc != code && !done)
            fprintf(stderr, "%s: k=%llu rc=%d\n", where,
                (unsigned long long)k, rc);
        CHECK(rc == code || done);
        if (!p->general || (mode == 1 && !heads)) {
            if (now != before || heads)
                fprintf(stderr, "%s: k=%llu reserved %llu before %llu "
                    "heads %llu\n", where, (unsigned long long)k,
                    (unsigned long long)now, (unsigned long long)before,
                    (unsigned long long)heads);
            CHECK(now == before && !heads);
        } else {
            CHECK(now >= before);
            if (mode == 2 && kind == EV_TX && !heads)
                prog_retained(resident, now - before);
        }
        CHECK(!wl_session_budget_denied(f.s));
        hooks_clear();
        CHECK(!wl_evaluation_control_reset(f.control));
        if (!done) CHECK(!until_done(f.s));
        (void)prog_head_rows(&f);
        if (reserved(&f) != final)
            fprintf(stderr, "%s: k=%llu after retry %llu, clean %llu\n",
                where, (unsigned long long)k,
                (unsigned long long)reserved(&f),
                (unsigned long long)final);
        CHECK(reserved(&f) == final);
        snapshot_check(&f);
        fixture_destroy(&f);
    }
}

/* The head rows that a controlled STEP leaves with `room` bytes free, its
 * inputs resident, and its rc. */
static uint64_t
prog_resident_denial(const prog_t *p, uint64_t room, int *rc)
{
    fixture_t f;
    fixture(&f, p->text);
    prog_prepare(&f, p, VIA_SEAL, false, true);
    CHECK(!until_done(f.raw));
    uint64_t before = reserved(&f);
    wl_columnar_memory_reservation_t blocker;
    wl_columnar_memory_reservation_init(&blocker);
    CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
            f.governor), BUDGET - before - room, &blocker));
    hooks_clear();
    *rc = until_done(f.s);
    uint64_t heads = prog_head_rows(&f);
    CHECK(wl_columnar_memory_release(&blocker));
    if (*rc) {
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
    }
    fixture_destroy(&f);
    return heads;
}

/* Governor denials: a blocker leaves `room` bytes free before the STEP,
 * growing by 64 until the STEP completes. Each denial returns ENOSPC; it
 * leaves no head row, or, where the program has a rule over resident inputs
 * only, the head rows that a controlled STEP with every input resident
 * leaves at the same room after the same denial. After the blocker's release
 * and a reset the STEP completes with the uncontrolled heads. */
static void
prog_denials(const prog_t *p, via_t via, bool swap)
{
    prog_where(p, via, swap, "denial");
    unsigned denials = 0, published = 0;
    bool passed = false;
    for (uint64_t room = 0; room <= UINT64_C(256) * 1024 && !passed;
        room += 64) {
        fixture_t f;
        fixture(&f, p->text);
        prog_prepare(&f, p, via, swap, false);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        CHECK(before + room <= BUDGET);
        wl_columnar_memory_reservation_t blocker;
        wl_columnar_memory_reservation_init(&blocker);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                f.governor), BUDGET - before - room, &blocker));
        hooks_clear();
        int rc = until_done(f.s);
        if (!rc) {
            passed = true;
        } else {
            if (rc != ENOSPC)
                fprintf(stderr, "%s: room %llu rc %d\n", where,
                    (unsigned long long)room, rc);
            CHECK(rc == ENOSPC && wl_session_budget_denied(f.s));
            uint64_t heads = prog_head_rows(&f);
            if (heads) {
                int resident_rc;
                uint64_t want = prog_resident_denial(p, room, &resident_rc);
                if (heads != want || resident_rc != ENOSPC)
                    fprintf(stderr, "%s: room %llu heads %llu, resident "
                        "%llu rc %d\n", where, (unsigned long long)room,
                        (unsigned long long)heads, (unsigned long long)want,
                        resident_rc);
                CHECK(heads == want && resident_rc == ENOSPC);
                published++;
            }
            denials++;
            CHECK(!wl_evaluation_control_reset(f.control));
        }
        CHECK(wl_columnar_memory_release(&blocker));
        if (rc) CHECK(!until_done(f.s));
        snapshot_check(&f);
        fixture_destroy(&f);
    }
    CHECK(passed && denials > published);
}

/* A cancellation the control first sees inside a spill read, and a fault
 * injected into the first spill read, over loaded inputs. */
static void
prog_reads(const prog_t *p, bool swap)
{
    for (int fault = 0; fault < 2; fault++) {
        prog_where(p, VIA_LOAD, swap, fault ? "read_fault" : "read_cancel");
        fixture_t f;
        fixture(&f, p->text);
        prog_prepare(&f, p, VIA_LOAD, swap, false);
        CHECK(!until_done(f.raw));
        uint64_t before = reserved(&f);
        hooks_clear();
        if (fault) {
            read_fault = 1;
        } else {
            read_cancel_control = f.control;
            read_cancel = true;
        }
        int rc = until_done(f.s);
        read_cancel_control = NULL;
        CHECK(!read_cancel && !read_fault);
        CHECK(rc == (fault ? EIO : WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(reserved(&f) == before && prog_head_rows(&f) == 0);
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
        snapshot_check(&f);
        fixture_destroy(&f);
    }
}

/* One route of a program, in both orders when there are two cold inputs. */
static void
prog_case(const prog_t *p, via_t via, const char *order)
{
    int first = order && !strcmp(order, "right-first") ? 1 : 0;
    int end = order ? first + 1 : (p->cold2 ? 2 : 1);
    for (int o = first; o < end; o++) {
        bool swap = o != 0;
        prog_parity(p, via, swap, false);
        prog_parity(p, via, swap, true);
        for (int mode = 1; mode <= 2; mode++) {
            prog_stops(p, via, swap, EV_SCAN, mode,
                p->scan_stride ? p->scan_stride : 1, false);
            if (p->join_stride)
                prog_stops(p, via, swap, EV_JOIN, mode, p->join_stride,
                    false);
        }
        prog_denials(p, via, swap);
        if (via == VIA_LOAD) prog_reads(p, swap);
    }
}

/* Arguments "third<run>": a third input, and a registry larger than three
 * relations, one run per group of programs. The after-both and right-two
 * sweeps can also select a single route and input order. */
static void
third_cases(const char *run, const char *part, const char *order)
{
    static const struct {
        const char *run, *name;
    } cases[] = {
        {"", "right_second_join"}, {"_self", "self_third_input"},
        {"_registry", "registry"}, {"_registry", "registry_join"},
        {"_registry", "registry_side"},
        {"_registry", "registry_side_compound"},
        {"_both_after", "both_third_after"},
        {"_both_mid", "both_third_mid"},
        {"_right_two", "right_two_cold"}
    };
    bool split_route_order = !strcmp(run, "_both_after")
        || !strcmp(run, "_right_two");
    if (order) {
        CHECK(split_route_order && part);
        CHECK(!strcmp(order, "left-first") || !strcmp(order, "right-first"));
    }
    size_t ran = 0;
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (strcmp(cases[i].run, run)) continue;
        const prog_t *p = find_prog(cases[i].name);
        if (part) {
            CHECK(!strcmp(run, "_self") || !strcmp(run, "_both_mid")
                || split_route_order);
            CHECK(!strcmp(part, "sealed") || !strcmp(part, "loaded"));
        }
        if (!part || !strcmp(part, "sealed")) prog_case(p, VIA_SEAL, order);
        if (!part || !strcmp(part, "loaded")) prog_case(p, VIA_LOAD, order);
        ran++;
    }
    CHECK(ran > 0);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

/* Argument "general_step": the seed shape, whose first STEP takes the general
 * observed transaction. Stops at every checkpoint of the transaction too; the
 * amounts held after a work-limit stop there are among those that the same
 * program holds with its inputs resident. */
static void
general_step_cases(void)
{
    const prog_t *p = find_prog("seed_shape");
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    for (int v = 0; v < 2; v++) {
        via_t via = v ? VIA_LOAD : VIA_SEAL;
        prog_parity(p, via, false, false);
        prog_parity(p, via, false, true);
        for (int mode = 1; mode <= 2; mode++) {
            prog_stops(p, via, false, EV_SCAN, mode, 1, false);
            prog_stops(p, via, false, EV_TX, mode, 1, false);
        }
        prog_denials(p, via, false);
        if (via == VIA_LOAD) prog_reads(p, false);
    }
    prog_stops(p, VIA_SEAL, false, EV_TX, 2, 1, true);
    CHECK(nretained[0] > 0);
    for (unsigned i = 0; i < nretained[0]; i++) {
        bool found = false;
        for (unsigned j = 0; j < nretained[1]; j++)
            found |= retained[0][i] == retained[1][j];
        if (!found)
            fprintf(stderr, "seed_shape: %llu bytes held, never resident\n",
                (unsigned long long)retained[0][i]);
        CHECK(found);
    }
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

/* ---- a head that is also an EDB ------------------------------------------ */

/* Programs whose head d is also an EDB holding the base fact d(9,9), each
 * with c filled as fill() fills it (#2301). `cold` names c for the
 * single-rule bodies that the cold rules admit, NULL for same-head rules
 * and negative reads that both sessions refuse to seal over. */
typedef struct {
    const char *name, *text, *cold, *extra;
} edb_prog_t;

#define EDB_D(cols) ".decl c(x:int64,y:int64)\n.decl d(" cols ")\nd(9,9).\n"
#define EDB_D3( \
            cols) ".decl c(x:int64,y:int64)\n.decl r(y:int64,z:int64)\n.decl d(" \
        cols ")\nd(9,9).\n"

static const edb_prog_t edb_progs[] = {
    {"antijoin", EDB_D("y:int64,x:int64")
     "d(y,x) :- c(x,y), !c(y,x).\n", NULL, NULL},
    {"filters", EDB_D("y:int64,x:int64")
     "d(y,x) :- c(x,y), x > 1, x < 90.\n", "c", NULL},
    {"count", EDB_D("x:int64,n:int64") "d(x,count(y)) :- c(x,y).\n", "c", NULL},
    {"min", EDB_D("x:int64,n:int64") "d(x,min(y)) :- c(x,y).\n", "c", NULL},
    {"self_join", EDB_D("x:int64,z:int64")
     "d(x,z) :- c(x,y), c(y,z).\n", "c", NULL},
    {"swap", EDB_D("y:int64,x:int64") "d(y,x) :- c(x,y).\n", "c", NULL},
    {"three_join", EDB_D3("x:int64,z:int64")
     "d(x,z) :- c(x,y), r(y,z).\n", "c", "r"},
    {"three_join_count", EDB_D3("x:int64,n:int64")
     "d(x,count(z)) :- c(x,y), r(y,z).\n", "c", "r"},
    {"same_head_filters", EDB_D("y:int64,x:int64")
     "d(y,x) :- c(x,y), x > 1.\nd(x,y) :- c(x,y), y > 5.\n", NULL, NULL},
    {"same_head", EDB_D("y:int64,x:int64")
     "d(y,x) :- c(x,y).\nd(x,y) :- c(x,y).\n", NULL, NULL},
    {"three_same_head", EDB_D3("x:int64,y:int64")
     "d(x,y) :- c(x,y), x > 1.\nd(x,y) :- r(x,y), y > 5.\n", NULL, "r"},
};

#define NEDB_PROGS (sizeof(edb_progs) / sizeof(edb_progs[0]))

static const edb_prog_t *
find_edb_prog(const char *name)
{
    for (size_t i = 0; i < NEDB_PROGS; i++)
        if (!strcmp(edb_progs[i].name, name)) return &edb_progs[i];
    CHECK(false);
    return NULL;
}

static void
edb_where(const edb_prog_t *p, int via, const char *what)
{
    snprintf(where_buf, sizeof(where_buf), "edb_head/%s/%s/%s", p->name,
        via < 0 ? "resident" : via == VIA_SEAL ? "seal" : "load", what);
    where = where_buf;
}

/* c filled in both sessions and, with `via` not negative, sealed or loaded
 * in both. */
static void
edb_prepare(fixture_t *f, const edb_prog_t *p, int via)
{
    fixture(f, p->text);
    if (!strcmp(p->name, "antijoin")) {
        const wl_plan_relation_t *r = f->plan->strata[0].relations;
        CHECK(r->op_count == 4 && r->ops[1].op == WL_PLAN_OP_ANTIJOIN);
    }
    if (via != VIA_LOAD) fill(f, "c", 2, PROG_ROWS, true);
    if (p->extra) fill(f, p->extra, 2, PROG_ROWS, true);
    if (via >= 0) cold_input(f, "c", 2, PROG_ROWS, 0, false, (via_t)via);
    registry_hash(f);
}

static void
edb_image(wl_session_t *s, image_t **m)
{
    *m = malloc(sizeof(**m));
    CHECK(*m);
    image_of(s, "d", *m);
}

/* The controlled session's d equals the uncontrolled session's. */
static bool
edb_equal(fixture_t *f)
{
    image_t *a, *b;
    edb_image(f->s, &a);
    edb_image(f->raw, &b);
    bool same = image_equal(a, b);
    if (!same)
        fprintf(stderr, "%s: d rows %u vs %u\n", where, a->count, b->count);
    free(a);
    free(b);
    return same;
}

/* A STEP, or a SNAPSHOT before it, equals the uncontrolled one; the first
 * STEP takes the general observed transaction and, over a cold c, its scan;
 * and the SNAPSHOT of the completed STEP reads the heads. */
static void
edb_parity(const edb_prog_t *p, int via, bool snapshot_first)
{
    edb_where(p, via, snapshot_first ? "snapshot_first" : "run");
    fixture_t f;
    edb_prepare(&f, p, via);
    hooks_clear();
    tx_checkpoints = 0;
    if (snapshot_first) {
        capture_t a = {0, 0}, b = {0, 0};
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &a));
        CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b));
        CHECK(tx_checkpoints > 0 && (via < 0 || checkpoints > 0));
        CHECK(a.rows && a.rows == b.rows && a.hash == b.hash);
        hooks_clear();
        tx_checkpoints = 0;
    }
    CHECK(!until_done(f.s));
    if (!snapshot_first)
        CHECK(tx_checkpoints > 0 && (via < 0 || checkpoints > 0));
    CHECK(!until_done(f.raw));
    CHECK(edb_equal(&f));
    snapshot_check(&f);
    fixture_destroy(&f);
}

/* Insert or remove one row in both sessions, STEP both and compare d. */
static void
edb_change(fixture_t *f, const char *name, int64_t a, int64_t b, bool insert)
{
    int64_t row[2] = {a, b};
    for (int i = 0; i < 2; i++) {
        wl_session_t *s = i ? f->raw : f->s;
        CHECK(!(insert ? wl_session_insert(s, name, row, 1, 2) :
            wl_session_remove(s, name, row, 1, 2)));
        CHECK(!until_done(s));
    }
    CHECK(edb_equal(f));
}

/* Over resident inputs, d is compared after each STEP of a sequence that
 * adds a base fact equal to a derived row, retracts the c row that derives
 * it and inserts it again, and removes the base fact. */
static void
edb_lifecycle(const edb_prog_t *p)
{
    edb_where(p, -1, "lifecycle");
    fixture_t f;
    edb_prepare(&f, p, -1);
    CHECK(!until_done(f.s));
    CHECK(!until_done(f.raw));
    CHECK(edb_equal(&f));
    edb_change(&f, "c", 3, 4, true);
    edb_change(&f, "d", 4, 3, true);
    edb_change(&f, "c", 3, 4, false);
    edb_change(&f, "c", 3, 4, true);
    edb_change(&f, "d", 4, 3, false);
    edb_change(&f, "c", 3, 7, true);
    if (p->extra) edb_change(&f, p->extra, 4, 8, true);
    snapshot_check(&f);
    fixture_destroy(&f);
}

/* A STEP stopped at checkpoint `k` of the kind, EV_TX, EV_SCAN or
 * EV_REDUCE, cancelled (mode 1) or at the work limit (2), returns the
 * stop's code with d as it was before the STEP and every reservation
 * unchanged, or, stopped after the publication, with the uncontrolled d or
 * the STEP completed. After a reset the STEP completes with the
 * uncontrolled d and a clean STEP's reservations. */
static void
edb_stop(const edb_prog_t *p, int via, ev_stop_t kind, int mode, uint64_t k,
    uint64_t bound, uint64_t final)
{
    fixture_t f;
    edb_prepare(&f, p, via);
    CHECK(!until_done(f.raw));
    image_t *pre, *raw;
    edb_image(f.s, &pre);
    edb_image(f.raw, &raw);
    uint64_t before = reserved(&f);
    hooks_clear();
    tx_checkpoints = 0;
    tx_stop_hit = false;
    if (kind == EV_TX) {
        tx_stop_at = k;
        tx_stop_mode = mode;
    } else {
        stop_at = k;
        stop_mode = mode;
        stop_child = kind == EV_REDUCE ? 1 : 0;
    }
    tx_bound = bound;
    int rc = until_done(f.s);
    tx_bound = 0;
    tx_stop_at = 0;
    tx_stop_mode = 0;
    stop_child = 0;
    CHECK(kind == EV_TX ? tx_stop_hit : stop_hit);
    image_t *post;
    edb_image(f.s, &post);
    uint64_t now = reserved(&f);
    int code = mode == 1 ? WL_EVALUATION_CONTROL_CANCELLED
        : WL_EVALUATION_CONTROL_WORK_LIMIT;
    bool kept = image_equal(pre, post), published = image_equal(raw, post);
    if ((rc && rc != code) || (rc && !kept && !published) ||
        (rc && kept && now != before) || (!rc && !published))
        fprintf(stderr, "%s: k=%llu rc=%d kept %d published %d reserved "
            "%llu before %llu\n", where, (unsigned long long)k, rc, kept,
            published, (unsigned long long)now, (unsigned long long)before);
    CHECK(rc ? rc == code && (kept ? now == before : published) :
        published);
    CHECK(!wl_session_budget_denied(f.s));
    hooks_clear();
    CHECK(!wl_evaluation_control_reset(f.control));
    if (rc) CHECK(!until_done(f.s));
    CHECK(edb_equal(&f));
    if (reserved(&f) != final)
        fprintf(stderr, "%s: k=%llu after retry %llu, clean %llu\n", where,
            (unsigned long long)k, (unsigned long long)reserved(&f),
            (unsigned long long)final);
    CHECK(reserved(&f) == final);
    free(pre);
    free(raw);
    free(post);
    fixture_destroy(&f);
}

/* Cancellations at every `stride`th checkpoint of the observed
 * transaction and, over a cold c, a cancellation and a work-limit stop at
 * every cold scan checkpoint, those of the kinds in `parts`: 1 the
 * transaction, 2 the scan, 4 the REDUCE, whose checkpoints are stopped the
 * same way. */
static void
edb_stops(const edb_prog_t *p, int via, uint64_t stride, unsigned parts)
{
    fixture_t f;
    edb_prepare(&f, p, via);
    CHECK(!until_done(f.raw));
    hooks_clear();
    tx_checkpoints = 0;
    CHECK(!until_done(f.s));
    image_t *m;
    edb_image(f.s, &m);
    free(m);
    uint64_t final = reserved(&f), tx = tx_checkpoints, scans = checkpoints,
        reduces = reduce_checkpoints;
    fixture_destroy(&f);
    CHECK(tx > 0 && (via < 0 || scans > 0));
    uint64_t bound = 2 * tx + 4096;
    edb_where(p, via, "tx_cancel");
    for (uint64_t k = 1; (parts & 1) && k <= tx; k += stride)
        edb_stop(p, via, EV_TX, 1, k, bound, final);
    for (int mode = 1; via >= 0 && mode <= 2; mode++) {
        edb_where(p, via, mode == 1 ? "cancel" : "work");
        for (uint64_t k = 1; (parts & 2) && k <= scans; k++)
            edb_stop(p, via, EV_SCAN, mode, k, bound, final);
        edb_where(p, via, mode == 1 ? "reduce_cancel" : "reduce_work");
        for (uint64_t k = 1; (parts & 4) && k <= reduces; k++)
            edb_stop(p, via, EV_REDUCE, mode, k, bound, final);
    }
    CHECK(!(parts & 4) || via < 0 || reduces > 0);
}

/* Governor denials: a blocker leaves `room` bytes free before the STEP,
 * growing by 256 until the STEP completes. Each denial returns ENOSPC with
 * d as it was before the STEP or, denied after the publication, the
 * uncontrolled d; after the blocker's release and a reset the STEP
 * completes with the uncontrolled d. */
static void
edb_denials(const edb_prog_t *p, int via)
{
    edb_where(p, via, "denial");
    unsigned denials = 0;
    bool passed = false;
    for (uint64_t room = 0; room <= UINT64_C(256) * 1024 && !passed;
        room += 256) {
        fixture_t f;
        edb_prepare(&f, p, via);
        CHECK(!until_done(f.raw));
        image_t *pre, *raw;
        edb_image(f.s, &pre);
        edb_image(f.raw, &raw);
        uint64_t before = reserved(&f);
        CHECK(before + room <= BUDGET);
        wl_columnar_memory_reservation_t blocker;
        wl_columnar_memory_reservation_init(&blocker);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                f.governor), BUDGET - before - room, &blocker));
        hooks_clear();
        int rc = until_done(f.s);
        if (!rc) {
            passed = true;
        } else {
            image_t *post;
            edb_image(f.s, &post);
            bool kept = image_equal(pre, post);
            if (rc != ENOSPC || (!kept && !image_equal(raw, post)))
                fprintf(stderr, "%s: room %llu rc %d kept %d\n", where,
                    (unsigned long long)room, rc, kept);
            CHECK(rc == ENOSPC && wl_session_budget_denied(f.s));
            CHECK(kept || image_equal(raw, post));
            free(post);
            denials++;
            CHECK(!wl_evaluation_control_reset(f.control));
        }
        CHECK(wl_columnar_memory_release(&blocker));
        if (rc) CHECK(!until_done(f.s));
        CHECK(edb_equal(&f));
        free(pre);
        free(raw);
        fixture_destroy(&f);
    }
    CHECK(passed && denials > 0);
}

/* A cancellation the control first sees inside a spill read, and a fault
 * injected into the first spill read, over a loaded c: the STEP returns the
 * code with d and every reservation as before it. */
static void
edb_reads(const edb_prog_t *p)
{
    for (int fault = 0; fault < 2; fault++) {
        edb_where(p, VIA_LOAD, fault ? "read_fault" : "read_cancel");
        fixture_t f;
        edb_prepare(&f, p, VIA_LOAD);
        CHECK(!until_done(f.raw));
        image_t *pre, *post;
        edb_image(f.s, &pre);
        uint64_t before = reserved(&f);
        hooks_clear();
        if (fault) {
            read_fault = 1;
        } else {
            read_cancel_control = f.control;
            read_cancel = true;
        }
        int rc = until_done(f.s);
        read_cancel_control = NULL;
        CHECK(!read_cancel && !read_fault);
        CHECK(rc == (fault ? EIO : WL_EVALUATION_CONTROL_CANCELLED));
        edb_image(f.s, &post);
        CHECK(image_equal(pre, post) && reserved(&f) == before);
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s));
        CHECK(edb_equal(&f));
        free(pre);
        free(post);
        fixture_destroy(&f);
    }
}

static unsigned seed_events, seed_mask;
static int seed_weight;
static void
seed_delta(const char *name, const int64_t *row, uint32_t width, int diff,
    void *data)
{
    (void)data;
    CHECK(!strcmp(name, "d") && width == 2 && row && (diff == 1 || diff == -1));
    CHECK((row[0] == 9 && row[1] == 9) || (row[0] == 4 && row[1] == 3));
    unsigned bit = row[0] == 9?1u:2u;
    CHECK(!(seed_mask & bit));
    seed_mask |= bit;
    seed_events++;
    seed_weight += diff;
}

/* A reverse edge suppresses the derived row. A base fact can keep it live. */
static void
edb_anti_changes(void)
{
    where = "edb_head/antijoin/mutation";
    seed_events = seed_mask = 0; seed_weight = 0;
    fixture_t f;
    fixture(&f, find_edb_prog("antijoin")->text);
    int64_t row[2] = {3, 4};
    CHECK(!wl_session_insert(f.s, "c", row, 1, 2));
    CHECK(!wl_session_insert(f.raw, "c", row, 1, 2));
    CHECK(wl_columnar_session_seal_join_input(f.s, "c", NULL,
        NULL) == WL_COLUMNAR_SPILL_UNSUPPORTED);
    CHECK(wl_columnar_session_seal_join_input(f.raw, "c", NULL,
        NULL) == WL_COLUMNAR_SPILL_UNSUPPORTED);
    wl_session_set_delta_cb(f.s, seed_delta, NULL);
    CHECK(!until_done(f.s) && !until_done(f.raw) && edb_equal(&f));
    CHECK(seed_events == 2 && seed_weight == 2 && seed_mask == 3);
    row[0] = 4; row[1] = 3;
    for (unsigned mode = 1; mode <= 2; mode++) {
        bool insert = mode == 1;
        for (unsigned i = 0; i < 2; i++) {
            wl_session_t *s = i?f.raw:f.s;
            CHECK(!(insert?wl_session_insert(s, "c", row, 1,
                2):wl_session_remove(s, "c", row, 1, 2)));
        }
        const col_rel_t *old = session_find_rel((wl_col_session_t *)f.s, "d");
        CHECK(old);
        col_relation_snapshot_t before = wl_columnar_relation_snapshot(old);
        uint64_t held = reserved(&f);
        seed_mask = seed_events = 0; seed_weight = 0;
        hooks_clear();
        stop_child = 2; stop_at = 1; stop_mode = mode;
        int rc = until_done(f.s);
        CHECK(stop_hit &&
            rc ==
            (insert?WL_EVALUATION_CONTROL_CANCELLED:
            WL_EVALUATION_CONTROL_WORK_LIMIT));
        CHECK(!seed_events && held == reserved(&f) &&
            old == session_find_rel((wl_col_session_t *)f.s, "d") &&
            wl_columnar_relation_snapshot_equal(before,
            wl_columnar_relation_snapshot(old)));
        hooks_clear(); stop_child = 0;
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!until_done(f.s) && !until_done(f.raw) && edb_equal(&f));
        CHECK(seed_mask == 2 && seed_events == 1 &&
            seed_weight == (insert?-1:1));
    }
    seed_mask = seed_events = 0; seed_weight = 0;
    edb_change(&f, "d", 4, 3, true);
    edb_change(&f, "c", 4, 3, true);
    CHECK(!seed_events);
    edb_change(&f, "d", 4, 3, false);
    CHECK(seed_mask == 2 && seed_events == 1 && seed_weight == -1);
    fixture_destroy(&f);
}

static unsigned batch_hits, batch_mode;
static bool later_batch;
static void
batch_stop(wl_evaluation_control_t *control, unsigned phase,
    uint64_t generation,
    uint32_t rows, uint64_t work)
{
    (void)generation; (void)rows; (void)work;
    if (phase != WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCE ||
        (later_batch && !recursive_round) || ++batch_hits != 1) return;
    if (batch_mode == 1) wl_evaluation_control_request_cancel(control);
    if (batch_mode == 2) CHECK(wl_evaluation_control_charge(control,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
}
static void
edb_batch_cases(void)
{
    CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "65536", 1));
    wl_columnar_join_pipeline_test_numeric_checkpoint = batch_stop;
    for (size_t i = 0; i < NEDB_PROGS; i++) {
        const edb_prog_t *p = &edb_progs[i];
        edb_parity(p, -1, false);
        edb_parity(p, -1, true);
        edb_lifecycle(p);
    }
    CHECK(batch_hits);
    CHECK(!setenv("WIRELOG_JOIN_BATCH_STRICT", "1", 1));
    const edb_prog_t *join = find_edb_prog("three_join");
    for (unsigned mode = 1; mode <= 2; mode++) {
        edb_where(join, -1, "batch_stop");
        fixture_t f;
        edb_prepare(&f, join, -1);
        wl_col_session_t *sess = (wl_col_session_t *)f.s;
        CHECK(sess->join_batch_seed_candidate && sess->join_batch_strict);
        CHECK(!until_done(f.raw));
        uint64_t held = reserved(&f);
        image_t *before, *after;
        edb_image(f.s, &before);
        batch_hits = 0; batch_mode = mode;
        int rc = until_done(f.s);
        batch_mode = 0;
        CHECK(batch_hits &&
            rc ==
            (mode ==
            1?WL_EVALUATION_CONTROL_CANCELLED:
            WL_EVALUATION_CONTROL_WORK_LIMIT));
        edb_image(f.s, &after);
        CHECK(image_equal(before, after) && held == reserved(&f));
        free(before); free(after);
        CHECK(!wl_evaluation_control_reset(f.control));
        batch_hits = 0;
        CHECK(!until_done(f.s) && batch_hits && edb_equal(&f) &&
            !sess->join_batch_fallback_count);
        fixture_destroy(&f);
    }
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    where = "edb_head/strict_product";
    fixture_t f;
    fixture(&f, EDB_D3("x:int64,z:int64") "d(x,z) :- c(x,y), r(a,z).\n");
    fill(&f, "c", 2, 2, true);
    fill(&f, "r", 2, 2, true);
    uint64_t held = reserved(&f);
    image_t *before, *after;
    edb_image(f.s, &before);
    CHECK(until_done(f.s) == ENOTSUP && until_done(f.raw) == ENOTSUP);
    edb_image(f.s, &after);
    CHECK(image_equal(before, after) && held == reserved(&f));
    free(before); free(after);
    fixture_destroy(&f);
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_STRICT"));
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
}

static unsigned recursive_mask;
static int recursive_weight;
static void
recursive_delta(const char *name, const int64_t *row, uint32_t width, int diff,
    void *data)
{
    (void)data;
    CHECK(!strcmp(name,
        "d") && row && width == 2 && row[0] == 9 && row[1] >= 9 &&
        row[1] <= 12);
    unsigned bit = 1u << (row[1]-9);
    CHECK(!(recursive_mask&bit) && (diff == 1 || diff == -1));
    recursive_mask |= bit;
    recursive_weight += diff;
}
static void
edb_recursive_join(void)
{
    where = "edb_head/recursive";
    const char *text = EDB_D("x:int64,z:int64") "d(x,z) :- d(x,y), c(y,z).\n";
    for (unsigned bad = 0; bad < 2; bad++) {
        fixture_t f;
        fixture(&f, text);
        const wl_plan_op_t *ops = f.plan->strata[0].relations[0].ops;
        CHECK(ops[1].project_count == 2 && ops[3].opaque_data);
        if (bad) ((wl_plan_op_exchange_t *)ops[3].opaque_data)->num_workers = 2;
        else ((uint32_t *)ops[1].project_indices)[1] = 0;
        uint64_t held = reserved(&f);
        hooks_clear();
        CHECK(until_done(f.s) == ENOTSUP && !join_checkpoints &&
            held == reserved(&f));
        fixture_destroy(&f);
    }
    for (unsigned observed = 0; observed < 2; observed++) {
        fixture_t f;
        fixture(&f, text);
        const wl_plan_stratum_t *st = f.plan->strata;
        CHECK(st->is_recursive && st->relations[0].op_count == 4 &&
            st->relations[0].ops[1].op == WL_PLAN_OP_JOIN &&
            st->relations[0].ops[3].op == WL_PLAN_OP_EXCHANGE &&
            st->bodies[0].ops[2].op == WL_PLAN_OP_MAP);
        int64_t edges[] = {9, 10, 10, 11, 11, 12};
        CHECK(!wl_session_insert(f.s, "c", edges, 3, 2));
        CHECK(!wl_session_insert(f.raw, "c", edges, 3, 2));
        if (observed) wl_session_set_delta_cb(f.s, recursive_delta, NULL);
        for (unsigned turn = 0; turn < 3; turn++) {
            if (turn) for (unsigned i = 0; i < 2; i++) {
                    wl_session_t *s = i?f.raw:f.s;
                    CHECK(!(turn == 1?wl_session_remove(s, "c", edges+2, 1,
                        2):wl_session_insert(s, "c", edges+2, 1, 2)));
                }
            recursive_mask = 0; recursive_weight = 0;
            CHECK(!until_done(f.raw));
            uint64_t held = reserved(&f);
            image_t *before, *after;
            edb_image(f.s, &before);
            hooks_clear();
            if (later_batch){
                CHECK(((wl_col_session_t *)f.s)->join_batch_seed_candidate &&
                    ((wl_col_session_t *)f.s)->join_batch_strict);
                batch_hits = recursive_round = 0;
                batch_mode = turn == 1?2:1;
            }else{
                stop_child = 2; stop_at = 1;
                stop_mode = turn == 1?2:1;
            }
            int rc = until_done(f.s);
            batch_mode = 0;
            CHECK((later_batch ? batch_hits > 0 : stop_hit) &&
                rc ==
                (turn ==
                1?WL_EVALUATION_CONTROL_WORK_LIMIT:
                WL_EVALUATION_CONTROL_CANCELLED));
            edb_image(f.s, &after);
            CHECK(image_equal(before,
                after) && !recursive_mask && held == reserved(&f));
            free(before); free(after);
            hooks_clear(); stop_child = 0;
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!until_done(f.s) && join_checkpoints && edb_equal(&f));
            const col_rel_t *d = session_find_rel((wl_col_session_t *)f.s, "d");
            const col_rel_t *raw = session_find_rel((wl_col_session_t *)f.raw,
                    "d");
            CHECK(d && raw && d->nrows == (turn == 1?2u:4u) && d->ncols == 2);
            CHECK(!!d->timestamps == !!raw->timestamps);
            if (d->timestamps) CHECK(!memcmp(d->timestamps, raw->timestamps,
                    d->nrows*sizeof(*d->timestamps)));
            for (unsigned i = 0; i < d->nrows; i++)
                CHECK(d->columns[0][i] == 9 &&
                    d->columns[1][i] == 9+(int64_t)i);
            CHECK(recursive_mask == observed*(turn?12u:15u) &&
                recursive_weight == (int)observed*(turn == 1?-2:turn?2:4));
        }
        recursive_mask = 0;
        edb_change(&f, "d", 9, 11, true);
        edb_change(&f, "c", 10, 11, false);
        CHECK(!recursive_mask);
        edb_change(&f, "d", 9, 11, false);
        CHECK(recursive_mask == observed*12u);
        fixture_destroy(&f);
    }
    fixture_t f;
    fixture(&f, text);
    int64_t seeds[] = {9, 12, 9, 10}, cycle[] = {10, 11, 11, 12, 12, 9};
    for (unsigned i = 0; i < 2; i++){
        wl_session_t *s = i?f.raw:f.s;
        CHECK(!wl_session_insert(s, "d", seeds, 2, 2));
        CHECK(!wl_session_insert(s, "c", cycle, 3, 2));
        CHECK(!until_done(s));
    }
    CHECK(edb_equal(&f) && session_find_rel((wl_col_session_t *)f.s,
        "d")->nrows == 4);
    fixture_destroy(&f);
    fixture(&f, text);
    fill(&f, "c", 2, PROG_ROWS, true);
    capture_t a = {0, 0}, b = {0, 0};
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &a));
    CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b));
    CHECK(a.rows && a.rows == b.rows && a.hash == b.hash);
    fixture_destroy(&f);
}

static void
edb_distinct_negative(void)
{
    where = "edb_head/negative_source";
    fixture_t f;
    fixture(&f, EDB_D3("y:int64,x:int64") "d(y,x) :- c(x,y), !r(y,x).\n");
    seed_mask = seed_events = 0; seed_weight = 0;
    wl_session_set_delta_cb(f.s, seed_delta, NULL);
    edb_change(&f, "c", 3, 4, true);
    CHECK(seed_mask == 3 && seed_weight == 2);
    seed_mask = seed_events = 0; seed_weight = 0;
    edb_change(&f, "r", 4, 3, true);
    CHECK(seed_mask == 2 && seed_weight == -1);
    seed_mask = seed_events = 0; seed_weight = 0;
    edb_change(&f, "r", 4, 3, false);
    CHECK(seed_mask == 2 && seed_weight == 1);
    fixture_destroy(&f);
}

static const qcase_t later_maps[] = {
    {"self_const_head_twice", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,k:int64)\n"
     "out(x,5) :- c(x,y), c(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, NULL, 0, 0, 0, false, .self = 2},
    {"self_between_const", ".decl c(x:int64,y:int64)\n"
     ".decl a(y:int64,z:int64)\n.decl out(x:int64,k:int64)\n"
     "out(x,5) :- c(x,y), a(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, "a", 2, 13, 0, false, .self = 1},
    {"self_between_arith", ".decl c(x:int64,y:int64)\n"
     ".decl a(y:int64,z:int64)\n.decl out(x:int64,k:int64)\n"
     "out(x,u+1) :- c(x,y), a(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, "a", 2, 13, 0, false, .self = 1},
    {"self_arith_head_twice", ".decl c(x:int64,y:int64)\n"
     ".decl out(x:int64,k:int64)\n"
     "out(x,u+1) :- c(x,y), c(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, NULL, 0, 0, 0, false, .self = 2},
    {"right_second_const_head", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,k:int64)\n"
     "out(x,5) :- a(x,y,w), a(y,v,u), c(v,z).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, "a", 3, 13, 0, true, .second = true},
    {"right_second_arith_head", ".decl a(x:int64,y:int64,w:int64)\n"
     ".decl c(v:int64,z:int64)\n.decl out(x:int64,k:int64)\n"
     "out(x,z+1) :- a(x,y,w), a(y,v,u), c(v,z).\n", "c", 2, 13, "VJJMC", 0,
     "out", NULL, "a", 3, 13, 0, true, .second = true},
    {"both_const_head_twice", BOTH2 ".decl out(x:int64,k:int64)\n"
     "out(x,5) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, "a", 2, 13, 0, true, .twice = true, .both = true},
    {"both_arith_head_twice", BOTH2 ".decl out(x:int64,k:int64)\n"
     "out(x,u+1) :- a(x,y), c(y,z), c(z,u).\n", "c", 2, 13, "VJJMC", 0, "out",
     NULL, "a", 2, 13, 0, true, .twice = true, .both = true},
};

static void
later_map_cases(void)
{
    for (unsigned i = 0; i < sizeof(later_maps)/sizeof(later_maps[0]); i++){
        const qcase_t *c = &later_maps[i];
        if (c->both) run_both(c);
        else {
            run_qcase(c, VIA_SEAL);
            run_qcase(c, VIA_LOAD);
        }
    }
    /* Reject malformed or differently typed lanes before taking ownership
     * of the cold input. Restoring the compiler lane permits sealing. */
    for (unsigned bad = 0; bad < 5; bad++){
        fixture_t f;
        fixture(&f, later_maps[3].text);
        fill(&f, "c", 2, 13, true);
        const wl_plan_relation_t *rp = f.plan->strata[0].relations;
        CHECK(rp->op_count == 5 && rp->ops[3].map_expr_count == 2);
        wl_plan_expr_buffer_t *expr = &rp->ops[3].map_exprs[1];
        CHECK(expr->size == 17);
        wl_plan_expr_buffer_t saved = *expr;
        uint8_t bytes[18] = {0};
        memcpy(bytes, expr->data, expr->size);
        expr->data = bytes;
        switch (bad){
        case 0: expr->size--; break;
        case 1: expr->size++; break;
        case 2: bytes[0] = WL_PLAN_EXPR_VAR_FLOAT; break;
        case 3: bytes[6] = '9'; break;
        default: bytes[16] = WL_PLAN_EXPR_ARITH_MOD; break;
        }
        uint64_t held = reserved(&f);
        CHECK(wl_columnar_session_seal_join_input(f.s, "c", NULL,
            NULL) == WL_COLUMNAR_SPILL_UNSUPPORTED);
        CHECK(held == reserved(&f));
        *expr = saved;
        cold_input(&f, "c", 2, 13, 0, false, VIA_SEAL);
        fixture_destroy(&f);
    }
    /* The tag is a valid VAR but col2 belongs to the symbol lane of a.
     * Restore the integer operand col7 and retry the same seal. */
    {
        fixture_t typed;
        fixture(&typed, ".decl a(x:int64,y:int64,w:symbol)\n"
            ".decl c(v:int64,z:int64)\n.decl out(x:int64,k:int64)\n"
            "a(1,2,\"p\"). a(2,3,\"q\").\n"
            "out(x,z+1) :- a(x,y,w), a(y,v,u), c(v,z).\n");
        fill(&typed, "c", 2, 13, true);
        const wl_plan_relation_t *rp = typed.plan->strata[0].relations;
        CHECK(rp->op_count == 5 && rp->ops[3].map_expr_count == 2);
        const wl_plan_expr_buffer_t *var = &rp->ops[3].map_exprs[1];
        CHECK(var->size == 17 && var->data[0] == WL_PLAN_EXPR_VAR &&
            var->data[6] == '7');
        var->data[6] = '2';
        uint64_t before = reserved(&typed);
        CHECK(wl_columnar_session_seal_join_input(typed.s, "c", NULL,
            NULL) == WL_COLUMNAR_SPILL_UNSUPPORTED);
        CHECK(before == reserved(&typed));
        var->data[6] = '7';
        cold_input(&typed, "c", 2, 13, 0, false, VIA_SEAL);
        CHECK(!until_done(typed.s) && !until_done(typed.raw));
        CHECK(head_rows(typed.s, "out") > 0);
        expect_heads(&typed, &later_maps[5]);
        fixture_destroy(&typed);
    }
    /* Cancel after the computed MAP and before the registry swap. */
    fixture_t f;
    const qcase_t *c = &later_maps[3];
    fixture(&f, c->text);
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw));
    capture_t delivery = {0, 0};
    uint64_t held = reserved(&f);
    hooks_clear();
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    downstream_phase = 11;
    tx_stop_hit = false;
    CHECK(wl_session_snapshot(f.s, capture_tuple,
        &delivery) == WL_EVALUATION_CONTROL_CANCELLED);
    downstream_phase = 0;
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    CHECK(tx_stop_hit && !delivery.rows && !head_rows(f.s,
        "out") && held == reserved(&f));
    CHECK(!wl_evaluation_control_reset(f.control));
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &delivery) && delivery.rows);
    expect_heads(&f, c);
    fixture_destroy(&f);
    stop_case(&later_maps[0], VIA_SEAL, 1, 0);
    stop_case(&later_maps[5], VIA_LOAD, 2, 2);
}

static unsigned downstream_mask;
static int downstream_weight;
static void
downstream_delta(const char *name, const int64_t *row, uint32_t width, int diff,
    void *data)
{
    (void)data;
    bool first = strcmp(name, "d") == 0;
    CHECK((first || strcmp(name, "e") == 0) && width == (first?2u:1u) && row);
    CHECK((row[0] == 9 || row[0] == 4 || (!first && row[0] == 7)) &&
        (!first || row[1] == (row[0] == 9?9:3)));
    unsigned bit = row[0] == 7?16u:(first?1u:4u)*(row[0] == 9?1u:2u);
    CHECK(!(downstream_mask&bit) && (diff == 1 || diff == -1));
    downstream_mask |= bit; downstream_weight += diff;
}
static void
edb_downstream(void)
{
    where = "edb_head/downstream";
    static const char *const programs[] = {
        EDB_D("y:int64,x:int64")
        ".decl e(x:int64)\nd(y,x) :- c(x,y), x > 1.\ne(x) :- d(x,y).\n",
        EDB_D("y:int64,x:int64")
        ".decl e(x:int64)\ne(7).\nd(y,x) :- c(x,y), x > 1.\ne(x) :- d(x,y).\n",
        (
            ".decl e(x:int64)\n.decl d(y:int64,x:int64)\n.decl c(x:int64,y:int64)\n"
            "e(7).\nd(9,9).\nd(y,x) :- c(x,y), x > 1.\ne(x) :- d(x,y).\n")
    };
    /* The input can be sealed or loaded before either head is evaluated.
     * Stop after both candidates exist, while the public images are old. */
    for (unsigned both = 0; both < 2; both++) for (unsigned load_input = 0;
            load_input < 2; load_input++){
            fixture_t f;
            fixture(&f, programs[both]);
            if (!load_input) fill(&f, "c", 2, 13, true);
            cold_input(&f, "c", 2, 13, 0, false, load_input?VIA_LOAD:VIA_SEAL);
            image_t *old_d, *old_e, *now;
            edb_image(f.s, &old_d);
            old_e = malloc(sizeof(*old_e)); now = malloc(sizeof(*now));
            CHECK(old_e && now);
            image_of(f.s, "e", old_e);
            CHECK(!until_done(f.raw));
            uint64_t held = reserved(&f);
            hooks_clear();
            capture_t delivery = {0, 0};
            downstream_phase = 11;
            tx_stop_mode = load_input?2:1;
            tx_stop_hit = false;
            int rc = wl_session_snapshot(f.s, capture_tuple, &delivery);
            downstream_phase = 0;
            tx_stop_mode = 0;
            CHECK(tx_stop_hit && checkpoints && !delivery.rows &&
                held == reserved(&f));
            CHECK(rc ==
                (load_input?WL_EVALUATION_CONTROL_WORK_LIMIT:
                WL_EVALUATION_CONTROL_CANCELLED));
            image_of(f.s, "d", now); CHECK(image_equal(old_d, now));
            image_of(f.s, "e", now); CHECK(image_equal(old_e, now));
            CHECK(!wl_evaluation_control_reset(f.control));
            hooks_clear();
            CHECK(!wl_session_snapshot(f.s, capture_tuple,
                &delivery) && checkpoints && delivery.rows &&
                edb_equal(&f));
            image_of(f.s, "e", now); image_of(f.raw, "e", old_e);
            CHECK(now->count && image_equal(now, old_e));
            snapshot_check(&f);
            free(old_d); free(old_e); free(now);
            fixture_destroy(&f);
        }
    for (unsigned mode = 0; mode < 12; mode++){
        unsigned observed = mode&1;
        if (mode & 2) CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "256", 1));
        fixture_t f;
        bool both = mode >= 4;
        fixture(&f, programs[mode/4]);
        CHECK(f.plan->edb_count == (both?3u:2u));
        if (mode & 2) CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
        CHECK(f.plan->stratum_count == 2);
        if (observed) wl_session_set_delta_cb(f.s, downstream_delta, NULL);
        for (unsigned turn = 0; turn < 3; turn++){
            int64_t row[] = {3, 4};
            for (unsigned i = 0; i < 2; i++){
                wl_session_t *s = i?f.raw:f.s;
                CHECK(!(turn == 1?wl_session_remove(s, "c", row, 1,
                    2):wl_session_insert(s, "c", row, 1, 2)));
            }
            CHECK(!until_done(f.raw));
            downstream_mask = 0; downstream_weight = 0;
            image_t *a, *b, *x, *y;
            edb_image(f.s, &a); b = malloc(sizeof(*b)); CHECK(b);
            image_of(f.s, "e", b);
            uint64_t held = reserved(&f);
            x = malloc(sizeof(*x)); y = malloc(sizeof(*y)); CHECK(x && y);
            /* PREPARE and ARENA_FREE are reached once for each seed.
             * Stop inside the second actor as well as its consumer. */
            static const unsigned phases[] = {8, 11, 88, 104, 84};
            for (unsigned stage = 0; stage < (both?5u:2u); stage++){
                hooks_clear();
                tx_stop_hit = false;
                tx_stop_mode = turn == 1?2:1;
                downstream_phase = phases[stage];
                downstream_skip = stage >= 2?1u:0u;
                int rc = until_done(f.s);
                downstream_phase = 0;
                tx_stop_mode = 0;
                int expected = turn ==
                    1?WL_EVALUATION_CONTROL_WORK_LIMIT:
                    WL_EVALUATION_CONTROL_CANCELLED;
                if (phases[stage] == 84) expected = ENOMEM;
                CHECK(!wl_columnar_session_test_fail_seed_arena_allocation);
                CHECK(tx_stop_hit && rc == expected);
                image_of(f.s, "d", x);
                image_of(f.s, "e", y);
                CHECK(image_equal(a, x) && image_equal(b, y));
                CHECK(!downstream_mask && held == reserved(&f));
                hooks_clear();
                CHECK(!wl_evaluation_control_reset(f.control));
            }
            /* Cancellation during retirement is past the publication cutoff. */
            downstream_phase = 15;
            tx_stop_hit = false;
            CHECK(!until_done(f.s) && tx_stop_hit && edb_equal(&f));
            downstream_phase = 0;
            image_of(f.s, "e", x); image_of(f.raw, "e", y);
            CHECK(image_equal(x, y));
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!until_done(f.s) && edb_equal(&f));
            image_of(f.s, "e", x); image_of(f.raw, "e", y);
            CHECK(image_equal(x, y));
            CHECK(downstream_mask == observed*(turn?10u:both?31u:15u) &&
                downstream_weight ==
                (int)observed*(turn == 1?-2:turn?2:both?5:4));
            free(a); free(b); free(x); free(y);
        }
        if (both){
            /* Each shadow can keep its own tuple alive after the source is
             * removed. Release them separately and require one deletion each. */
            const char *names[] = {"d", "e", "c", "d", "e"};
            int64_t rows[][2] = {{4, 3}, {4, 0}, {3, 4}, {4, 3}, {4, 0}};
            image_t *a = malloc(sizeof(*a)), *b = malloc(sizeof(*b));
            CHECK(a && b);
            for (unsigned k = 0; k < 5; k++){
                downstream_mask = 0; downstream_weight = 0;
                for (unsigned i = 0; i < 2; i++){
                    wl_session_t *s = i?f.raw:f.s;
                    uint32_t width = k == 1 || k == 4?1:2;
                    CHECK(!(k < 2?wl_session_insert(s, names[k], rows[k], 1,
                        width):
                        wl_session_remove(s, names[k], rows[k], 1, width)));
                    CHECK(!until_done(s));
                }
                image_of(f.s, "e", a); image_of(f.raw, "e", b);
                CHECK(edb_equal(&f) && image_equal(a, b));
                CHECK(downstream_mask == observed*(k == 3?2u:k == 4?8u:0u));
                CHECK(downstream_weight == -(int)(observed && k >= 3));
            }
            free(a); free(b);
        }
        fixture_destroy(&f);
    }
    for (unsigned both = 0; both < 2; both++){
        fixture_t f;
        fixture(&f, programs[both]);
        fill(&f, "c", 2, PROG_ROWS, true);
        capture_t a = {0, 0}, b = {0, 0};
        wl_columnar_memory_reservation_t blocker;
        wl_columnar_memory_reservation_init(&blocker);
        CHECK(wl_columnar_memory_reserve(wl_columnar_memory_governor_ref_get(
                f.governor), BUDGET-reserved(&f), &blocker));
        CHECK(wl_session_snapshot(f.s, capture_tuple,
            &a) == ENOSPC && !a.rows && wl_session_budget_denied(f.s));
        CHECK(wl_columnar_memory_release(&blocker));
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &a));
        CHECK(!wl_session_snapshot(f.raw, capture_tuple, &b));
        CHECK(a.rows && a.rows == b.rows && a.hash == b.hash);
        fixture_destroy(&f);
    }
}

/* Argument "edb_head": the admitted programs equal the uncontrolled
 * session, resident and, for the single-rule bodies, sealed and loaded,
 * with a STEP first and with a SNAPSHOT first; over resident inputs also
 * through the lifecycle. Also check the routes of two-EDB
 * programs whose head is not an EDB. */
static void
edb_head_cases(void)
{
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    for (size_t i = 0; i < NEDB_PROGS; i++) {
        const edb_prog_t *p = &edb_progs[i];
        for (int via = -1; via <= (p->cold ? (int)VIA_LOAD : -1); via++)
            for (int first = 0; first < 2; first++)
                edb_parity(p, via, first != 0);
        edb_lifecycle(p);
    }
    edb_downstream();
    edb_distinct_negative();
    edb_recursive_join();
    CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "65536", 1));
    CHECK(!setenv("WIRELOG_JOIN_BATCH_STRICT", "1", 1));
    wl_columnar_join_pipeline_test_numeric_checkpoint = batch_stop;
    later_batch = true;
    edb_recursive_join();
    later_batch = false;
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_STRICT"));
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
    edb_anti_changes();
    edb_batch_cases();
    /* A two-EDB single-rule program whose head is not an EDB keeps the
     * plain route, and the seed shape the general one. */
    {
        where = "edb_head/route";
        fixture_t f;
        fixture(&f, ".decl c(x:int64,y:int64)\n.decl r(y:int64,z:int64)\n"
            ".decl out(x:int64,z:int64)\nout(x,z) :- c(x,y), r(y,z).\n");
        fill(&f, "c", 2, PROG_ROWS, true);
        fill(&f, "r", 2, PROG_ROWS, true);
        tx_checkpoints = 0;
        CHECK(!until_done(f.s) && tx_checkpoints == 0);
        fixture_destroy(&f);
        fixture(&f, find_prog("seed_shape")->text);
        fill(&f, "c", 2, PROG_ROWS, true);
        fill(&f, "d", 1, PROG_ROWS, true);
        tx_checkpoints = 0;
        CHECK(!until_done(f.s) && tx_checkpoints > 0);
        fixture_destroy(&f);
    }
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

/* Arguments "edb_head_stops_<program>[_cold]": one program's stops,
 * resident or over a sealed c, its denials, and over a loaded c its spill
 * reads; the COUNT over a cold c in two runs, the second, "_reduce", with
 * the REDUCE stops, the denials and the reads. */
static void
edb_stop_cases(const char *run)
{
    static const struct {
        const char *run, *name;
        bool cold;
        unsigned parts; /* Those of edb_stops, and 8 the denials and the
                         * reads. */
    } runs[] = {
        {"_antijoin", "antijoin", false, 11},
        {"_batch", "three_join", false, 11},
        {"_filters", "filters", false, 11},
        {"_filters_cold", "filters", true, 11},
        {"_count", "count", false, 15},
        {"_count_cold", "count", true, 3},
        {"_count_cold_reduce", "count", true, 12},
        {"_three_join", "three_join", false, 11},
        {"_three_join_cold", "three_join", true, 11},
        {"_same_head_filters", "same_head_filters", false, 11},
        {"_same_head", "same_head", false, 11},
    };
    size_t i = 0;
    while (i < sizeof(runs) / sizeof(runs[0]) && strcmp(runs[i].run, run))
        i++;
    CHECK(i < sizeof(runs) / sizeof(runs[0]));
    const edb_prog_t *p = find_edb_prog(runs[i].name);
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    int via = runs[i].cold ? (int)VIA_SEAL : -1;
    bool batch = !strcmp(run, "_batch");
    if (batch) CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "256", 1));
    edb_stops(p, via, batch ? 12 : 3, runs[i].parts & 7);
    if (runs[i].parts & 8) {
        edb_denials(p, via);
        if (runs[i].cold) edb_reads(p);
    }
    if (batch) CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

/* ---- INLINE compound inputs ---------------------------------------------- */

/* A cold input with an INLINE compound column read by a JOIN (#2301), run with
 * the arguments "inline", "inline_both" and "inline_both_last", each split in
 * two by a second run with the suffix "_tail" so that each run takes about
 * half the time of the whole. The "inline" runs take the cases over one cold
 * input; the others take those over two, with the first input sealed or loaded
 * first in the "inline_both" runs and last in the "inline_both_last" runs. The
 * first part compares the cases with the uncontrolled session, over two inputs
 * only in "inline_both", which takes both orders; stops at every checkpoint of
 * the scans with each mode on both routes, at every JOIN checkpoint and every
 * REDUCE checkpoint after the JOIN; cancels and faults spill reads in the scan
 * of the first input and in that of the copy; and runs the denials, over two
 * cold inputs all but the last case's denial with its inputs loaded. The tail
 * runs that denial, the work of the full STEP on both routes and the
 * evaluating SNAPSHOT's sweep. */
static void
inline_exact(const char *name, bool both, int order)
{
    if (both) both_order(!order, VIA_SEAL);
    uint64_t sealed = exact_case(find_qcase(name), VIA_SEAL);
    if (both) both_order(!order, order ? VIA_SEAL : VIA_LOAD);
    uint64_t loaded = exact_case(find_qcase(name), VIA_LOAD);
    if (sealed != loaded)
        fprintf(stderr, "exact %s: sealed %llu loaded %llu\n", name,
            (unsigned long long)sealed, (unsigned long long)loaded);
    CHECK(sealed == loaded);
}

static void
inline_cases(const char *run, const char *part)
{
    /* A "_both" tail splits into its "both" shape and two halves of its
     * "rebind" shape: the second takes the session stops of the sealed
     * evaluating case and the loaded one. */
    bool both_shape = !part || !strcmp(part, "both");
    bool rebind_children = !part || !strcmp(part, "rebind");
    bool rebind_session = !part || !strcmp(part, "rebind_session");
    bool rebind_shape = rebind_children || rebind_session;
    if (part) CHECK((!strcmp(run, "_both_tail")
            || !strcmp(run, "_both_last_tail"))
            && (both_shape || rebind_shape));
    size_t len = strlen(run);
    bool tail = len >= 5 && !strcmp(run + len - 5, "_tail");
    bool last = !strncmp(run, "_both_last", 10);
    bool two = !strncmp(run, "_both", 5);
    CHECK(len == (size_t)(tail ? 5 : 0) + (two ? 5 : 0) + (last ? 5 : 0));
    for (size_t i = 0; i < NQCASES && !tail; i++) {
        if (!qcases[i].inl || qcases[i].both != two) continue;
        if (two) {
            if (!last) run_both(&qcases[i]);
            continue;
        }
        run_qcase(&qcases[i], VIA_SEAL);
        run_qcase(&qcases[i], VIA_LOAD);
    }
    wl_columnar_session_test_observed_transaction_checkpoint = tx_checkpoint;
    if (!two && !tail) {
        static const char *const few[] = {
            "inline_join_few", "inline_filter_join_few", "right_inline_few",
            "self_inline_few"
        };
        for (size_t i = 0; i < sizeof(few) / sizeof(few[0]); i++) {
            for (int mode = 1; mode <= 2; mode++) {
                stop_case(find_qcase(few[i]), VIA_SEAL, mode, 0);
                stop_case(find_qcase(few[i]), VIA_LOAD, mode, 0);
            }
            stop_case(find_qcase(few[i]), VIA_SEAL, 2, 2);
            stop_case(find_qcase(few[i]), VIA_LOAD, 1, 2);
        }
        stop_case(find_qcase("inline_join_count_few"), VIA_SEAL, 1, 1);
        stop_case(find_qcase("inline_join_count_few"), VIA_LOAD, 2, 1);
        join_fault_case(find_qcase("right_inline"));
        join_fault_case(find_qcase("self_inline"));
        read_cancel_case(find_qcase("inline_join"));
        read_fault_case(find_qcase("inline_join"));
        read_cancel_case(find_qcase("self_inline"));
        read_fault_case(find_qcase("self_inline"));
        read_cancel_case(find_qcase("right_inline"));
        read_fault_case(find_qcase("right_inline"));
        read_cancel_right_case(find_qcase("self_inline"));
        read_fault_right_case(find_qcase("self_inline"));
        static const char *const denied[] = {
            "inline_join", "inline_filter_join", "right_inline",
            "self_inline", "inline_join_count"
        };
        for (size_t i = 0; i < sizeof(denied) / sizeof(denied[0]); i++) {
            denial_case(find_qcase(denied[i]), VIA_SEAL);
            denial_case(find_qcase(denied[i]), VIA_LOAD);
        }
    }
    if (!two && tail) {
        static const char *const exact[] = {
            "inline_join", "inline_join_count", "right_inline", "self_inline"
        };
        for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++)
            inline_exact(exact[i], false, 0);
        static const char *const ev[] = {
            "inline_join_few", "right_inline_few", "self_inline_few"
        };
        for (size_t i = 0; i < sizeof(ev) / sizeof(ev[0]); i++) {
            evaluating_case(find_qcase(ev[i]), VIA_SEAL, 1, true, true);
            evaluating_case(find_qcase(ev[i]), VIA_LOAD, 7, false, true);
        }
    }
    for (int order = last; two && order < 1 + last; order++) {
        static const char *const reads[] = {
            "both_inline_right", "both_inline_left", "both_inline_both",
            "rebind_inline"
        };
        static const char *const few[] = {
            "both_inline_right_few", "rebind_inline_few"
        };
        for (size_t i = 0; !tail && i < sizeof(few) / sizeof(few[0]); i++) {
            both_order(!order, VIA_SEAL);
            for (int mode = 1; mode <= 2; mode++) {
                stop_case(find_qcase(few[i]), VIA_SEAL, mode, 0);
                stop_case(find_qcase(few[i]), VIA_LOAD, mode, 0);
            }
            stop_case(find_qcase(few[i]), VIA_SEAL, 2, 2);
            both_order(!order, VIA_LOAD);
            stop_case(find_qcase(few[i]), VIA_LOAD, 1, 2);
        }
        if (!tail) {
            both_order(!order, VIA_SEAL);
            join_fault_case(find_qcase("both_inline_right"));
            join_fault_case(find_qcase("rebind_inline"));
            both_order(!order, VIA_LOAD);
            for (size_t i = 0; i < sizeof(reads) / sizeof(reads[0]); i++) {
                read_cancel_case(find_qcase(reads[i]));
                read_fault_case(find_qcase(reads[i]));
                read_cancel_right_case(find_qcase(reads[i]));
                read_fault_right_case(find_qcase(reads[i]));
            }
        }
        /* The first part runs every denial but the loaded one of the last
         * case, which the tail runs. */
        both_order(!order, VIA_SEAL);
        for (size_t i = 0; i < sizeof(reads) / sizeof(reads[0]); i++) {
            bool late = i + 1 == sizeof(reads) / sizeof(reads[0]);
            if (!tail) denial_case(find_qcase(reads[i]), VIA_SEAL);
            both_order(!order, VIA_LOAD);
            if (tail == late && rebind_children)
                denial_case(find_qcase(reads[i]), VIA_LOAD);
            both_order(!order, VIA_SEAL);
        }
        if (!tail) continue;
        if (both_shape) inline_exact("both_inline_both", true, order);
        if (rebind_children) inline_exact("rebind_inline", true, order);
        both_order(!order, VIA_SEAL);
        if (both_shape)
            evaluating_case(find_qcase("both_inline_both_few"), VIA_SEAL, 1,
                true, true);
        if (rebind_shape)
            evaluating_case(find_qcase("rebind_inline_few"), VIA_SEAL, 1,
                rebind_children, rebind_session);
        if (rebind_session) {
            both_order(!order, VIA_LOAD);
            evaluating_case(find_qcase("rebind_inline_few"), VIA_LOAD, 7,
                false, true);
        }
    }
    both_order(true, VIA_SEAL);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
}

static unsigned schema_bytes, schema_misses, schema_matches, schema_stop;
static unsigned denial_scans;

static void
denial_scan(void)
{
    denial_scans++;
}

static void
schema_byte(wl_evaluation_control_t *control, size_t offset, char want,
    char have)
{
    schema_bytes++;
    if (want != have) schema_misses++;
    if (!want && !have) schema_matches++;
    if (offset != 80 || !schema_stop) return;
    if (schema_stop == 1 && want == have) return;
    if (schema_stop == 2 && want != have) return;
    if (schema_stop == 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    schema_stop = 0;
}

static unsigned wide_slices, wide_trace;
static bool wide_stop;

static void
wide_checkpoint(wl_evaluation_control_t *control,
    const wl_columnar_cold_scan_attempt_t *a)
{
    resolve_bound(control, a);
    if (a->phase == WL_COLUMNAR_COLD_SCAN_ATTEMPT_SCRATCH)
        decode_work = a->decode_work;
    if (a->phase == WL_COLUMNAR_COLD_SCAN_ATTEMPT_TYPES && a->trace_op)
        wide_trace++;
    if (a->phase != WL_COLUMNAR_COLD_SCAN_ATTEMPT_RESOLVE ||
        !a->decode_lane) return;
    CHECK(a->decode_lane == 255u * ++wide_slices);
    if (wide_stop && wide_slices == 2)
        wl_evaluation_control_request_cancel(control);
}

static void
wide_registry(void)
{
    where = "wide_registry";
    const qcase_t *c = find_qcase("filter_after_map");
    fixture_t f;
    plan_edit = 5;
    fixture(&f, c->text);
    prepare(&f, c, VIA_LOAD);
    CHECK(!until_done(f.raw) && head_rows(f.raw, "out"));
    uint64_t held = reserved(&f);
    wide_stop = true;
    wl_columnar_ops_test_cold_scan_checkpoint = wide_checkpoint;
    capture_t got = {0};
    CHECK(wl_session_snapshot(f.s, capture_tuple, &got) ==
        WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(wide_slices == 2 && !got.rows && !head_rows(f.s, "out"));
    CHECK(held == reserved(&f) && !wl_session_budget_denied(f.s));
    CHECK(!wl_evaluation_control_reset(f.control));
    wide_stop = false;
    wide_slices = 0;
    resolve_seen = false;
    CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
    CHECK(wide_slices == 4 && wide_trace == 2);
    CHECK(got.rows == head_rows(f.raw, "out"));
    CHECK(decode_work == expected_decode_work(&f, c));
    expect_heads(&f, c);
    wl_columnar_ops_test_cold_scan_checkpoint = NULL;
    fixture_destroy(&f);
}

static void
cold_pending(void)
{
    const qcase_t *c = find_qcase("both_twice");
    where = "cold_pending";
    for (unsigned order = 0; order < 2; order++) {
        fixture_t f;
        fixture(&f, case_text(c));
        const char *first = order ? c->right : c->cold;
        const char *last = order ? c->cold : c->right;
        CHECK(wl_columnar_session_begin_cold_input(f.s, first) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_begin_cold_input(f.s, last) ==
            WL_COLUMNAR_SPILL_OK);
        int64_t row[] = {1, 1};
        CHECK(wl_columnar_session_append_cold_input(f.s, first, row, 1, 2) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_finish_cold_input(f.s, first) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_finish_cold_input(f.s, first) ==
            WL_COLUMNAR_SPILL_INVALID);
        capture_t got = {0};
        uint64_t held = reserved(&f);
        CHECK(wl_session_step(f.s) == EBUSY);
        CHECK(wl_session_snapshot(f.s, capture_tuple, &got) == EBUSY);
        CHECK(!got.rows && held == reserved(&f));
        CHECK(wl_columnar_session_append_cold_input(f.s, last, row, 1, 2) ==
            WL_COLUMNAR_SPILL_OK);
        CHECK(wl_columnar_session_finish_cold_input(f.s, last) ==
            WL_COLUMNAR_SPILL_OK);
        capture_t expected = {0};
        capture_tuple("out", row, 2, &expected);
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
        CHECK(got.rows == 1 && got.hash == expected.hash);
        fixture_destroy(&f);
    }
}

static void
cold_registry(void)
{
    enum { N = 8 };
    char names[N][82], text[4096];
    size_t used = 0;
    where = "cold_registry";
    for (unsigned i = 0; i < N; i++) {
        memset(names[i], 'a', 80);
        names[i][80] = (char)('a' + i);
        names[i][81] = 0;
        used += snprintf(text + used, sizeof(text) - used,
                ".decl %s(x:int64,y:int64)\n.decl h%u(y:int64,x:int64)\n"
                "h%u(y,x) :- %s(x,y).\n", names[i], i, i, names[i]);
        CHECK(used < sizeof(text));
    }
    for (unsigned order = 0; order < 2; order++) {
        fixture_t f;
        fixture(&f, text);
        for (unsigned i = 0; i < N; i++)
            cold_input(&f, names[order ? N - 1 - i : i], 2, i + 1, 0,
                false, VIA_LOAD);
        capture_t expected = {0}, got = {0};
        CHECK(!wl_session_snapshot(f.raw, capture_tuple, &expected));
        CHECK(expected.rows == N * (N + 1) / 2);
        wl_columnar_memory_governor_t *g =
            wl_columnar_memory_governor_ref_get(f.governor);
        uint64_t before = wl_columnar_memory_reserved(g);
        schema_stop = order + 1;
        wl_columnar_eval_plan_test_cold_byte = schema_byte;
        int rc = order ? wl_session_snapshot(f.s, capture_tuple, &got) :
            until_done(f.s);
        CHECK(!schema_stop && rc == (order ?
            WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(!got.rows && !wl_session_budget_denied(f.s));
        CHECK(wl_columnar_memory_reserved(g) == before);
        CHECK(!head_rows(f.s, "h0") && !head_rows(f.s, "h7"));
        CHECK(!wl_evaluation_control_reset(f.control));
        schema_bytes = schema_matches = schema_misses = 0;
        if (!order) CHECK(!until_done(f.s));
        CHECK(schema_matches == (order ? 0 : N));
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &got));
        CHECK(got.rows == expected.rows && got.hash == expected.hash);
        CHECK(schema_matches == N && schema_misses == N * (N - 1) / 2);
        CHECK(schema_bytes == 82 * N + 81 * schema_misses);
        wl_columnar_eval_plan_test_cold_byte = NULL;
        fixture_destroy(&f);
    }
}

static void
schema_registry(void)
{
    char a[82], b[82], text[600];
    memset(a, 'a', 80); a[80] = 0;
    memcpy(b, a, 80); b[80] = 'b'; b[81] = 0;
    snprintf(text, sizeof(text), ".decl %s(x:int64,y:int64)\n"
        ".decl %s(y:int64,z:int64)\n.decl out(x:int64,z:int64)\n"
        "out(x,z) :- %s(x,y), %s(y,z).\n", a, b, a, b);
    qcase_t c = { .cold = b, .width = 2, .rows = 13, .right = a,
                  .right_width = 2, .right_rows = 13, .both = true,
                  .head = "out" };
    where = "schema_registry";
    for (unsigned mode = 1; mode <= 2; ++mode) {
        fixture_t f;
        fixture(&f, text);
        both_left_via = mode == 1 ? VIA_LOAD : VIA_SEAL;
        prepare(&f, &c, both_left_via);
        CHECK(!until_done(f.raw) && head_rows(f.raw, "out") == 13);
        wl_columnar_memory_governor_t *g =
            wl_columnar_memory_governor_ref_get(f.governor);
        uint64_t before = wl_columnar_memory_reserved(g);
        denial_scans = schema_bytes = schema_matches = schema_misses = 0;
        schema_stop = mode;
        wl_columnar_session_test_schema_byte = schema_byte;
        wl_columnar_session_test_denial_scan = denial_scan;
        capture_t got = {0};
        int rc = wl_session_snapshot(f.s, capture_tuple, &got);
        CHECK(!schema_stop && rc == (mode == 1 ?
            WL_EVALUATION_CONTROL_CANCELLED :
            WL_EVALUATION_CONTROL_WORK_LIMIT));
        CHECK(!got.rows && !head_rows(f.s,
            "out") && !wl_session_budget_denied(f.s));
        CHECK(wl_columnar_memory_reserved(g) == before);
        CHECK(!wl_evaluation_control_reset(f.control));
        schema_bytes = schema_matches = schema_misses = 0;
        CHECK(!wl_session_snapshot(f.s, capture_tuple, &got) && got.rows == 13);
        CHECK(schema_matches == 2 && schema_misses == 1 && schema_bytes == 244);
        denial_scans = 0;
        CHECK(!until_done(f.s));
        CHECK(!wl_session_budget_denied(f.s) && !denial_scans);
        wl_columnar_session_test_schema_byte = NULL;
        wl_columnar_session_test_denial_scan = NULL;
        expect_heads(&f, &c);
        fixture_destroy(&f);
    }
}

int
main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "schema_registry")) {
        schema_registry();
        cold_registry();
        cold_pending();
        wide_registry();
        wl_columnar_ops_test_cold_scan_checkpoint = cold_checkpoint;
        wl_columnar_join_test_attempt_checkpoint = join_checkpoint;
        for (unsigned i = 0; i < 2; i++) {
            via_t via = i ? VIA_LOAD : VIA_SEAL;
            twice_third_case(via, false);
            twice_absent_case(via, "right_twice", 0);
            twice_absent_case(via, "right_twice_between", ENOTSUP);
        }
        return 0;
    }
    wl_columnar_ops_test_cold_scan_checkpoint = cold_checkpoint;
    wl_columnar_ops_test_reduce_attempt_checkpoint = reduce_checkpoint;
    wl_columnar_join_test_attempt_checkpoint = join_checkpoint;
    if (argc == 2 && !strcmp(argv[1], "snapshot_recovery")) {
        wl_columnar_session_test_observed_transaction_checkpoint =
            tx_checkpoint;
        for (int mode = 1; mode <= 2; mode++)
            for (unsigned first = 0; first < 2; first++) {
                prog_snapshot_recovery(VIA_LOAD, mode, first != 0);
                prog_snapshot_recovery(VIA_SEAL, mode, first != 0);
            }
        return 0;
    }
    static const struct {
        const char *name;
        void (*run)(void);
    } right_parts[] = {
        {"later_maps", later_map_cases},
        {"right", right_cases},
        {"right_after_filter", right_after_filter_cases},
        {"right_second", right_second_cases},
        {"right_second_filter", right_second_filter_cases},
    };
    for (size_t i = 0; argc > 1 && i < sizeof(right_parts)
        / sizeof(right_parts[0]); i++) {
        if (strcmp(argv[1], right_parts[i].name))
            continue;
        right_parts[i].run();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources %s: ok\n", argv[1]);
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "twice")) {
        twice_cases();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources twice: ok\n");
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "self")) {
        CHECK(argc == 2 || (argc == 3 && (!strcmp(argv[2], "stops")
            || !strcmp(argv[2], "denials"))));
        if (argc == 2 || !strcmp(argv[2], "stops")) self_stops_and_faults();
        if (argc == 2 || !strcmp(argv[2], "denials")) self_denials_and_parity();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources self: ok\n");
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "snapshot")) {
        snapshot_cases();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources snapshot: ok\n");
        return 0;
    }
    if (argc > 1 && !strncmp(argv[1], "evaluating", 10)) {
        evaluating_cases(argv[1] + 10, argc, argc > 2 ? argv[2] : NULL);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources %s: ok\n", argv[1]);
        return 0;
    }
    if (argc > 1 && !strncmp(argv[1], "third", 5)) {
        CHECK(argc <= 4);
        third_cases(argv[1] + 5, argc >= 3 ? argv[2] : NULL,
            argc == 4 ? argv[3] : NULL);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources %s: ok\n", argv[1]);
        return 0;
    }
    if (argc > 1 && !strncmp(argv[1], "inline", 6)) {
        CHECK(argc <= 3);
        inline_cases(argv[1] + 6, argc == 3 ? argv[2] : NULL);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources %s: ok\n", argv[1]);
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "edb_head")) {
        edb_head_cases();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources edb_head: ok\n");
        return 0;
    }
    if (argc > 1 && !strncmp(argv[1], "edb_head_stops", 14)) {
        edb_stop_cases(argv[1] + 14);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources %s: ok\n", argv[1]);
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "general_step")) {
        general_step_cases();
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources general_step: ok\n");
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "turns")) {
        turns_cases(0);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources turns: ok\n");
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "turns_last")) {
        turns_cases(1);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources turns_last: ok\n");
        return 0;
    }
    if (argc > 1 && !strcmp(argv[1], "both")) {
        if (argc == 2) both_cases(0, 2);
        else if (argc == 3 && !strcmp(argv[2], "left-first")) both_cases(0, 1);
        else {
            CHECK(argc == 3 && !strcmp(argv[2], "right-first"));
            both_cases(1, 2);
        }
        wl_columnar_join_test_attempt_checkpoint = NULL;
        printf("evaluation_cold_sources both: ok\n");
        return 0;
    }
    for (size_t i = 0; i < NQCASES; i++) {
        if (qcases[i].cold_right || qcases[i].self || qcases[i].inl)
            continue;
        run_qcase(&qcases[i], VIA_SEAL);
        run_qcase(&qcases[i], VIA_LOAD);
    }
    for (int mode = 1; mode <= 2; mode++) {
        stop_case(find_qcase("projection"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("projection"), VIA_LOAD, mode, 0);
        stop_case(find_qcase("wide"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("sum_filtered"), VIA_SEAL, mode, 0);
        stop_case(find_qcase("sum_few"), VIA_SEAL, mode, 1);
        stop_case(find_qcase("count_few"), VIA_LOAD, mode, 1);
        stop_case(find_qcase("filter_few"), VIA_SEAL, mode, 0);
    }
    /* The JOIN's sweeps are long; each stop mode runs on one route. */
    stop_case(find_qcase("filter_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("pair_few"), VIA_LOAD, 1, 2);
    /* After a JOIN only the REDUCE's checkpoints are swept, with a
     * cancellation; stops at the scan and JOIN checkpoints before it are
     * not run for this shape. */
    stop_case(find_qcase("count_join_few"), VIA_SEAL, 1, 1);
    /* A JOIN with two keys: a work-limit stop at every JOIN checkpoint, and
     * a cancellation at every REDUCE checkpoint after one. */
    stop_case(find_qcase("composite_few"), VIA_SEAL, 2, 2);
    stop_case(find_qcase("composite_count_few"), VIA_SEAL, 1, 1);
    stop_case(find_qcase("later_keys_few"), VIA_SEAL, 2, 2);
    parked_destroy_case(find_qcase("wide"));
    parked_destroy_case(find_qcase("sum_filtered"));
    parked_destroy_case(find_qcase("filter_join"));
    parked_destroy_case(find_qcase("count_join"));
    overflow_case(VIA_SEAL, false);
    overflow_case(VIA_LOAD, false);
    overflow_case(VIA_LOAD, true);
    divergence_case("count_many");
    divergence_case("pair_many");
    read_cancel_case(find_qcase("projection"));
    read_cancel_case(find_qcase("sum_filtered"));
    read_cancel_case(find_qcase("filter_join"));
    read_cancel_case(find_qcase("count_join"));
    read_fault_case(find_qcase("projection"));
    read_fault_case(find_qcase("sum_filtered"));
    read_fault_case(find_qcase("filter_join"));
    read_fault_case(find_qcase("count_join"));
    denial_case(find_qcase("projection"), VIA_SEAL);
    denial_case(find_qcase("projection"), VIA_LOAD);
    denial_case(find_qcase("sum_filtered"), VIA_SEAL);
    denial_case(find_qcase("sum_filtered"), VIA_LOAD);
    denial_case(find_qcase("filter_few"), VIA_SEAL);
    denial_case(find_qcase("count_wide_join"), VIA_SEAL);
    const char *exact[] = {"projection", "sum_filtered", "filter_join",
                           "count_join", "composite_join", "later_keys_join"};
    for (int i = 0; i < 6; i++) {
        uint64_t sealed = exact_case(find_qcase(exact[i]), VIA_SEAL);
        uint64_t loaded = exact_case(find_qcase(exact[i]), VIA_LOAD);
        if (sealed != loaded)
            fprintf(stderr, "exact %s: sealed %llu loaded %llu\n", exact[i],
                (unsigned long long)sealed, (unsigned long long)loaded);
        CHECK(sealed == loaded);
    }
    for (size_t i = 0; i < NREFUSALS; i++) {
        refusal_case(&refusals[i], VIA_SEAL);
        refusal_case(&refusals[i], VIA_LOAD);
    }
    mode_refusals();
    parked_callback();
    parked_cancel_case();
    right_insert_case(find_qcase("pair_join"), VIA_SEAL);
    right_insert_case(find_qcase("pair_join"), VIA_LOAD);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    printf("evaluation_cold_sources: ok\n");
    return 0;
}
