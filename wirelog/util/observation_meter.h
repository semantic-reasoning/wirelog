/*
 * observation_meter.h - measurement-only evaluation-control interval meter
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 *
 * Internal header. With -Dwirelog_observation_meter=true (Linux only) every
 * evaluation-control observation records how many user-space instructions
 * ran since the previous one, keyed by the pair of call sites. Without the
 * option every macro below expands to nothing. See
 * docs/implementation/2300/OBSERVATION_METER.md (#2370).
 */
#ifndef WIRELOG_UTIL_OBSERVATION_METER_H
#define WIRELOG_UTIL_OBSERVATION_METER_H

#ifdef WL_OBSERVATION_METER
/* An observation reached through a public charge or a driver tag. */
void wl_observation_meter_mark(const void *site);
/* A locked sample inside the controller. Directly after a public mark it is
 * the same observation; otherwise it is an observation of its own. */
void wl_observation_meter_mark_inner(const void *site);
/* Forget the previous observation, so no interval spans this point. */
void wl_observation_meter_reset(void);
#define WL_OBSERVATION_METER_MARK() \
        wl_observation_meter_mark(__builtin_return_address(0))
#define WL_OBSERVATION_METER_MARK_INNER() \
        wl_observation_meter_mark_inner(__builtin_return_address(0))
#else
#define WL_OBSERVATION_METER_MARK() ((void)0)
#define WL_OBSERVATION_METER_MARK_INNER() ((void)0)
#endif

#endif /* WIRELOG_UTIL_OBSERVATION_METER_H */
