"""Apply only the reviewed portfolio settings; never print the environment."""
import argparse
import os
import stat
import tempfile
from pathlib import Path

SETTINGS = {
    'OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT': ('0.50', '0.70'),
    'OIL_PORTFOLIO_RISK_ENABLED': (None, 'true'),
    'OIL_MAX_GROUP_RISK_PCT': (None, '0.01'),
}


def prepare(text):
    lines = text.splitlines(keepends=True)
    found = set()
    for i, line in enumerate(lines):
        key, sep, value = line.partition('=')
        key = key.strip()
        if not sep or key not in SETTINGS:
            continue
        if key in found:
            raise ValueError(f'Повтор настройки {key}; автоматическое изменение отменено.')
        found.add(key)
        old, new = SETTINGS[key]
        if value.strip() not in {old, new}:
            raise ValueError(f'Неожиданная настройка {key}; автоматическое изменение отменено.')
        lines[i] = f'{key}={new}\n'
    if 'OIL_CASH_MANAGER_MAX_PORTFOLIO_PCT' not in found:
        raise ValueError('Не найден исходный предел фонда; изменение отменено.')
    if lines and not lines[-1].endswith('\n'):
        lines[-1] += '\n'
    for key in SETTINGS.keys() - found:
        lines.append(f'{key}={SETTINGS[key][1]}\n')
    return ''.join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env', type=Path, default=Path(__file__).resolve().parents[1]/'.env')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    target = args.env.resolve()
    original_stat = target.stat()
    original = target.read_text()
    updated = prepare(original)
    if not args.apply:
        print('Проверено: можно применить три согласованные настройки.')
        return
    fd, name = tempfile.mkstemp(prefix='.portfolio-policy-', dir=target.parent)
    try:
        with os.fdopen(fd, 'w') as stream:
            os.fchown(stream.fileno(), original_stat.st_uid, original_stat.st_gid)
            os.fchmod(stream.fileno(), stat.S_IMODE(original_stat.st_mode))
            stream.write(updated)
            stream.flush()
            os.fsync(stream.fileno())
        if target.read_text() != original:
            raise RuntimeError('Настройки изменились во время проверки; запись отменена.')
        os.replace(name, target)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    print('Применены: предел фонда 70%, портфельная проверка, риск группы 1%.')


if __name__ == '__main__':
    main()
