#!/usr/bin/env python3
"""Symbolize an observation-interval meter report (#2370).

Usage: observation_meter_report.py BINARY REPORT [TOP]

Each report row is one pair of consecutive observation sites with the
largest, count and summed user-space instruction counts measured between
them (one counter read subtracted). Sites are return addresses, symbolized
with addr2line; the driver's public entry and exit tags print by name.
"""
import subprocess
import sys


def symbols(binary):
    """Map interesting symbol names to their link-time addresses."""
    wanted = {'wl_observation_meter_mark', 'observation_meter_public_entry',
              'observation_meter_public_exit'}
    out = subprocess.run(['nm', binary], capture_output=True, text=True,
                         encoding='utf-8', check=True).stdout
    found = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[2] in wanted:
            found[parts[2]] = int(parts[0], 16)
    return found


def main():
    binary, report = sys.argv[1], sys.argv[2]
    top = int(sys.argv[3]) if len(sys.argv) > 3 else 40
    known = symbols(binary)
    rows, anchor = [], None
    with open(report, encoding='utf-8') as handle:
        for line in handle:
            if line.startswith('# anchor'):
                anchor = int(line.split()[2], 16)
            elif not line.startswith('#'):
                site, target, peak, count, total = line.split()
                rows.append((int(peak), int(site, 16), int(target, 16),
                             int(count), int(total)))
    base = anchor - known['wl_observation_meter_mark']
    tags = {known[name] + base: name.upper()
            for name in ('observation_meter_public_entry',
                         'observation_meter_public_exit') if name in known}
    addresses = sorted({r[1] for r in rows} | {r[2] for r in rows})
    lookup = [a for a in addresses if a not in tags]
    out = subprocess.run(
        ['addr2line', '-f', '-C', '-e', binary]
        + [hex(a - base - 1) for a in lookup],
        capture_output=True, text=True, encoding='utf-8',
        check=True).stdout.splitlines()
    names = dict(tags)
    for i, address in enumerate(lookup):
        function, location = out[2 * i], out[2 * i + 1].split(' ')[0]
        if '/wirelog/' in location:
            location = location.split('/wirelog/')[-1]
        names[address] = '%s %s' % (location, function)
    rows.sort(reverse=True)
    print('max count mean  from -> to')
    for peak, site, target, count, total in rows[:top]:
        print('%6d %8d %6d  %s -> %s' % (peak, count, total // count,
                                         names[site], names[target]))


if __name__ == '__main__':
    main()
