#!/usr/bin/env bash
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"

mode=${1:-}
list_file=$(mktemp)
trap 'rm -f "$list_file"' EXIT

case "$mode" in
  "") git diff --cached --name-only -z --diff-filter=ACMR >"$list_file" ;;
  --all) git ls-files -z >"$list_file" ;;
  -h|--help)
    echo "usage: $0 [--all]"
    echo "  no argument: scan staged files"
    echo "  --all:       scan all tracked files"
    exit 0
    ;;
  *)
    echo "unknown argument: $mode" >&2
    echo "usage: $0 [--all]" >&2
    exit 2
    ;;
esac

if [ ! -s "$list_file" ]; then
  echo "no files to scan"
  exit 0
fi

found=0
while IFS= read -r -d '' file; do
  [ -n "$file" ] || continue
  result=$(git cat-file blob ":$file" | perl -e '
    use strict;
    use warnings;

    my $file = shift @ARGV;
    binmode STDIN;
    local $/;
    my $data = <STDIN>;
    exit 0 if !defined $data || index($data, "\0") >= 0;

    my @high = (
      [qr/-----BEGIN [A-Z ]*PRIVATE KEY-----/, "private key"],
      [qr/\bAKIA[0-9A-Z]{16}\b/, "AWS access key"],
      [qr/\bASIA[0-9A-Z]{16}\b/, "AWS secret key"],
      [qr/\bgh[pousr]_[A-Za-z0-9]{20,}\b/, "GitHub token"],
      [qr/\bgithub_pat_[A-Za-z0-9_]{20,}\b/, "GitHub token"],
      [qr/\bxox[baprs]-[A-Za-z0-9-]{10,}\b/, "Slack token"],
      [qr/\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b/, "JWT"],
      [qr#\b(?:mysql|redis|postgres|postgresql|mongodb(?:\+srv)?|amqp)://[^/\s:@]+:[^@\s]+@#i, "credential URL"],
    );

    my $generic = qr/(?:password|passwd|pwd|secret|token|api[_-]?key|client[_-]?secret|access[_-]?key)\s*(?::=|:|=)\s*["\x27]([^"\x27]{6,})["\x27]/i;
    my $env_assignment = qr/(?:PASSWORD|PASSWD|PWD|SECRET|TOKEN|API_KEY|CLIENT_SECRET|ACCESS_KEY)=([^\s#]+)/;

    sub is_placeholder {
      my ($value) = @_;
      my $lower = lc $value;
      return 1 if $lower =~ /^(?:test|test[-_]|sectest|secfixture|secxxx|fixture|dummy|example|sample|placeholder|changeme|change-me|your-|redacted|\.\.\.|<|改成|实际|密码|口令|随机|\$|\+)/;
      return 1 if $lower =~ /^(?:password|secret|token|none|null|nil|worker-secret|localfixtureonly\@2026|reader\@2026|writer\@2026|regctl)$/;
      return 1 if $lower =~ /(?:\*\*\*)/;
      return 0;
    }

    my $line = 0;
    for my $text (split /\n/, $data, -1) {
      $line++;
      for my $check (@high) {
        my ($re, $label) = @$check;
        if ($text =~ $re) {
          print "$file:$line: high-confidence $label\n";
          exit 1;
        }
      }

      while ($text =~ /$generic/g) {
        my $value = $1;
        next if is_placeholder($value);
        next if $value =~ /^(?:\+|os\.|p\.|cfg\.|config\.|strings\.|fmt\.)/;
        print "$file:$line: possible credential\n";
        exit 1;
      }

      if ($file =~ m{(?:^|/)\.env(?:\.|$)}) {
        while ($text =~ /$env_assignment/g) {
          my $value = $1;
          next if is_placeholder($value);
          next if $value =~ /^(?:0|1|true|false|yes|no|on|off)$/i;
          print "$file:$line: possible credential in env file\n";
          exit 1;
        }
      }
    }
    exit 0;
  ' "$file") || {
    printf '%s\n' "$result"
    found=1
  }
done <"$list_file"

if [ "$found" -ne 0 ]; then
  echo "secret scan failed; rotate any real credential before rewriting history" >&2
  exit 1
fi

echo "secret scan passed"
