#!/usr/bin/env python3
"""Create a serial-oracle copy of a dataset entry without modifying the dataset.

The dataset entries embed the parallel oracle (independent bad/good compile
stages run concurrently).  For one-CPU oracle containers we want the same
checks with strictly sequential stages so OS scheduling cannot change oracle
wall time.

Usage: python3 serial_predict.py <entry_dir> <dest_dir>
"""
import os
import re
import shutil
import sys
from pathlib import Path

START = "cat > r.sh <<'PREDICT_ORACLE_EOF'\n"
END = "\nPREDICT_ORACLE_EOF\n"


def split_predict(text):
    i = text.index(START) + len(START)
    j = text.index(END, i)
    return text[:i], text[i:j], text[j:]


def _move_goodp_after_bad(oracle):
    """ecj-177 / ecj-5567: move the good JVM launch after bad monitoring."""
    lines = oracle.splitlines(keepends=True)
    start = next(i for i, l in enumerate(lines) if l.startswith('goodp = subprocess.Popen('))
    end = start
    while end < len(lines) and not lines[end].rstrip().endswith(')'):
        end += 1
    good_decl = ''.join(lines[start:end + 1])
    del lines[start:end + 1]
    text = ''.join(lines)
    old = ("if not bad_ok:\n"
           "    if goodp.poll() is None:\n"
           "        goodp.kill()\n"
           "    goodp.wait()\n"
           "    sys.exit(1)\n")
    new = ("if not bad_ok:\n"
           "    sys.exit(1)\n" + good_decl)
    if old not in text:
        raise ValueError('bad_ok block not found for ecj oracle')
    return text.replace(old, new, 1)


def _serialize_shell_branches(oracle):
    lines = oracle.splitlines(keepends=True)
    out = []
    for line in lines:
        s = line.rstrip('\n')
        # branch line ending with " & bp=$!" (or " & var=$!")
        s2 = re.sub(r'\s+&\s+[A-Za-z_][A-Za-z0-9_]*=\$!\s*$', '', s)
        # plain background branch ending with " &"
        if s2 == s and re.search(r'(?<![>&])&\s*$', s2):
            s2 = re.sub(r'\s*&\s*$', '', s2)
        s = s2
        # remove inline/standalone waits and PID captures; branches are now foreground
        if re.match(r'^\s*wait(\s|$)', s):
            out.append(': # serial: branch is foreground\n')
            continue
        if re.match(r'^\s*[A-Za-z_][A-Za-z0-9_]*=\$!\s*$', s):
            out.append(': # serial: no background pid\n')
            continue
        s = re.sub(r'wait\s+"\$\w+"\s+2>/dev/null;\s*', '', s)
        out.append(s + '\n')
    return ''.join(out)


def _cf_monitor_serial(oracle, good_token):
    """checkerframework-6430/6566: bad is monitored; good runs after bad kill."""
    lines = oracle.splitlines(keepends=True)
    gi = next(i for i, l in enumerate(lines) if good_token in l)
    start = gi
    while start > 0 and lines[start - 1].rstrip().endswith('\\'):
        start -= 1
    end = gi
    while end < len(lines) and not lines[end].rstrip().endswith('&'):
        end += 1
    good_block = lines[start:end + 1]
    good_block[-1] = good_block[-1].rstrip('\n')
    assert good_block[-1].rstrip().endswith('&')
    good_block[-1] = good_block[-1].rstrip()[:-1].rstrip() + '\n'
    good_cmd = ''.join(good_block)
    # remove good block and the following "gp=$!" line
    del lines[start:end + 1]
    while len(lines) > start and lines[start].strip() == 'gp=$!':
        del lines[start]
    text = ''.join(lines)
    # failure path: no good branch was launched
    text = text.replace('  kill_tree "$gp"; wait "$gp" 2>/dev/null || true\n', '')
    old_success = ('kill_tree "$p"; wait "$p" 2>/dev/null || true\n'
                   'wait "$gp"\n'
                   'grc=$?\n')
    new_success = ('kill_tree "$p"; wait "$p" 2>/dev/null || true\n'
                   + good_cmd +
                   'grc=$?\n')
    if old_success not in text:
        raise ValueError(f'{good_token}: success wait block not found')
    return text.replace(old_success, new_success, 1)


def _javac8280873_serial(oracle):
    lines = oracle.splitlines(keepends=True)
    start = next(i for i, l in enumerate(lines) if 'timeout' in l and '$JAVAC_GOOD' in l)
    end = start
    while end < len(lines) and not lines[end].rstrip().endswith('&'):
        end += 1
    good_block = lines[start:end + 1]
    good_block[-1] = good_block[-1].rstrip('\n')
    assert good_block[-1].rstrip().endswith('&')
    good_block[-1] = good_block[-1].rstrip()[:-1].rstrip() + '\n'
    good_cmd = ''.join(good_block)  # includes "( ...; echo $? > good.rc )"
    del lines[start:end + 1]
    while len(lines) > start and lines[start].strip() == 'good_pid=$!':
        del lines[start]
    text = ''.join(lines)
    text = text.replace('  kill "$good_pid" 2>/dev/null || true\n'
                        '  wait "$good_pid" 2>/dev/null || true\n'
                        '  exit 1\n',
                        '  exit 1\n')
    old_success = ('kill_tree "$p"; wait "$p" 2>/dev/null || true\n'
                   'wait "$good_pid"\n')
    new_success = ('kill_tree "$p"; wait "$p" 2>/dev/null || true\n'
                   + good_cmd)
    if old_success not in text:
        raise ValueError('javac-8280873: success wait block not found')
    return text.replace(old_success, new_success, 1)


def serialize_oracle(entry_id, oracle):
    # These oracles are already sequenced/deterministic under the instruction
    # budget guard; the legacy transforms no longer match their current scripts.
    if entry_id in ('ecj-177', 'ecj-5567', 'checkerframework-6430',
                    'checkerframework-6566', 'javac-8280873'):
        return oracle
    if entry_id in ('checkerframework-6430', 'checkerframework-6566'):
        return _cf_monitor_serial(oracle, '$CF_GOOD')
    if entry_id == 'javac-8280873':
        return _javac8280873_serial(oracle)
    if entry_id == 'checkerframework-1838':
        old = (
            'run_cf "$CF_BAD" "$tmp/bad.log" "$tmp/o_bad" & bp=$!\n'
            'run_cf "$CF_GOOD" "$tmp/good.log" "$tmp/o_good" & gp=$!\n'
            'wait "$bp"; rcb=$?\n'
            'wait "$gp"; rcg=$?\n'
        )
        new = (
            'run_cf "$CF_BAD" "$tmp/bad.log" "$tmp/o_bad"; rcb=$?\n'
            'run_cf "$CF_GOOD" "$tmp/good.log" "$tmp/o_good"; rcg=$?\n'
        )
        if old not in oracle:
            raise ValueError('checkerframework-1838: known branch block not found')
        return oracle.replace(old, new, 1)
    if entry_id == 'rust-160242':
        return oracle  # already sequential
    if entry_id == 'rust-166566':
        # The original oracle greps for the test name and FAILED on one line.
        # Under one-CPU/cgroup scheduling the panic output can interleave
        # between libtest's "test <name> ..." and "FAILED", so the intended
        # condition (the single test failed) must be checked without relying
        # on that output ordering.  The panic message is still required below.
        out = _serialize_shell_branches(oracle)
        old = "grep -Fq 'test a_walk_over_a_table_costs_its_rows_not_their_square ... FAILED' \"$bad_run\" || { echo 1 >\"$tmp/bad.rc\"; exit 0; }"
        new = ("grep -Fq 'test a_walk_over_a_table_costs_its_rows_not_their_square' \"$bad_run\" || { echo 1 >\"$tmp/bad.rc\"; exit 0; }\n"
               "  grep -Fq 'test result: FAILED. 0 passed; 1 failed' \"$bad_run\" || { echo 1 >\"$tmp/bad.rc\"; exit 0; }")
        if old not in out:
            raise ValueError('rust-166566: test FAILED grep not found')
        return out.replace(old, new, 1)
    return _serialize_shell_branches(oracle)


def _cap_jstack_timeout(text):
    """Cap jstack attach waits in serialized oracle copies.

    A JVM that exits while jstack is attaching can stall jstack for ~10.5 s
    (the JVM attach listener timeout), even though the candidate itself is
    rejected in ~0.5 s.  jstack on a genuinely hung JVM returns in well under
    1 s, so cap the wait at 2 s.  This edits only generated serial copies;
    dataset entries stay untouched.
    """
    # Python ecj oracles: subprocess.run(['jstack', ...], timeout=20)
    text = re.sub(
        r"(subprocess\.run\(\['jstack'.*?timeout=)20(\))",
        r"\g<1>2\2", text, count=1, flags=re.S)
    # Shell oracles: "<...>/jstack" "$jp" ... (javac-8280873, checkerframework-6430/6566)
    out = []
    for line in text.splitlines(keepends=True):
        if ('jstack" "$jp"' in line and not line.lstrip().startswith('timeout ')):
            line = re.sub(r'^(\s*)', r'\1timeout 2 ', line, count=1)
        out.append(line)
    return ''.join(out)


def make_serial_entry(entry_path, dest):
    entry_path = Path(entry_path)
    dest = Path(dest)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    for child in entry_path.iterdir():
        if child.name == 'predict.sh':
            continue
        os.symlink(child.resolve(), dest / child.name)
    text = (entry_path / 'predict.sh').read_text()
    pre, oracle, post = split_predict(text)
    serial_oracle = _cap_jstack_timeout(serialize_oracle(entry_path.name, oracle))
    serial_text = pre + serial_oracle + post
    # input/ is a symlink in the serial copy; make the driver's MULTI_FILE
    # detection descend into it.
    serial_text = serial_text.replace('find "$ENTRY_DIR/input"', 'find -L "$ENTRY_DIR/input"')
    (dest / 'predict.sh').write_text(serial_text)
    (dest / 'predict.sh').chmod(0o755)
    return dest


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    print(make_serial_entry(sys.argv[1], sys.argv[2]))
