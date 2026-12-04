#!/usr/bin/env python3
"""Generate internal/par's SQL token table from TDengine's parTokenizer.c.

The C scanner classifies a word in two steps: tGetToken (parTokenizer.c:612) decides the shape --
space, punctuation, quoted name, number, or a bare identifier -- and tKeywordCode (:586) looks the
bare identifier up, upper-cased, in keywordTable (:33-553). Only that table decides which words are
keywords, so it -- not the lemon grammar -- is what a client-side insert parser has to agree with.
Most TK_* numbers come from a generated grammar header that is not in the source tree, and none of
them cross a wire or a file, so this script emits its own enumeration and keeps the C names as
comments.

Two things the table is not clean about, both reproduced rather than smoothed over:

  * keywordTable lists FULL, RELOAD and META_ONLY twice. taosHashPut replaces the entry, so the last
    row wins; the script asserts the duplicates agree and says so if they ever stop doing that.
  * isIdChar (:556-566) is the identifier rule and is byte-identical between 3.3.6.0 and 3.4.4.2
    (measured), which is why one table serves both generations.

Usage:
    ./gen/gen_token.py [--src ~/Work/go/src/github.com/taosdata/TDengine] [--out DIR]

Pass --src at a `git show ver-3.3.6.0:...` export directory to diff the two generations' tables.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys

DEFAULT_SRC = os.path.expanduser("~/Work/go/src/github.com/taosdata/TDengine")
DEFAULT_OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "internal", "par")

KEYWORD_RE = re.compile(r'^\s*\{\s*"([A-Za-z0-9_]+)"\s*,\s*(TK_[A-Za-z0-9_]+)\s*\}\s*,?\s*$')
ISID_START = "static const char isIdChar[]"
FUNC_START = "uint32_t tGetToken("

# The tokens tGetToken itself assigns, which keywordTable does not list. They are named here rather
# than discovered so a token the scanner can produce but nothing declares is a hard error at build
# time instead of a silently missing name.
NK_TOKENS = [
    "TK_NK_SPACE", "TK_NK_COMMENT", "TK_NK_ILLEGAL", "TK_NK_OCT", "TK_NK_NIL",
    "TK_NK_COLON", "TK_NK_MINUS", "TK_NK_ARROW", "TK_NK_LP", "TK_NK_RP", "TK_NK_SEMI",
    "TK_NK_PLUS", "TK_NK_STAR", "TK_NK_SLASH", "TK_NK_HINT", "TK_NK_PH", "TK_NK_REM",
    "TK_NK_EQ", "TK_NK_LE", "TK_NK_NE", "TK_NK_LSHIFT", "TK_NK_LT", "TK_NK_GE",
    "TK_NK_RSHIFT", "TK_NK_GT", "TK_NK_BANG_NE", "TK_NK_BITOR", "TK_NK_CONCAT",
    "TK_NK_COMMA", "TK_NK_BITAND", "TK_NK_BITNOT", "TK_NK_QUESTION", "TK_NK_ID",
    "TK_NK_STRING", "TK_NK_DOT", "TK_NK_BIN", "TK_NK_HEX", "TK_NK_INTEGER", "TK_NK_FLOAT",
    "TK_NK_VARIABLE", "TK_NK_IPTOKEN", "TK_NK_ALIAS", "TK_NK_BOOL",
]


def go_name(c_name):
    """TK_NK_IPTOKEN -> tokNKIPTOKEN-style identifier with the C name kept readable."""
    assert c_name.startswith("TK_"), c_name
    return "tok" + c_name[3:].title().replace("_", "")


def parse_keywords(path):
    table = {}
    order = []
    start = None
    with open(path) as f:
        lines = f.readlines()
    for i, line in enumerate(lines):
        if line.startswith("static SKeyword keywordTable[]"):
            start = i
            break
    if start is None:
        sys.exit("%s: no keywordTable" % path)
    for i in range(start + 1, len(lines)):
        line = lines[i]
        if line.startswith("};"):
            break
        m = KEYWORD_RE.match(line.rstrip("\n"))
        if not m:
            if line.strip() and not line.strip().startswith(("//", "/*", "*")):
                sys.exit("%s:%d: unparsed keyword row: %s" % (path, i + 1, line.rstrip()))
            continue
        word, tok = m.group(1), m.group(2)
        if word in table and table[word] != tok:
            # taosHashPut would replace the first entry, so the later one is what the C uses. Saying
            # so loudly is the point: an upstream split here means the two rows disagree in behavior.
            print("%s:%d: %s is listed twice, as %s then %s; last wins"
                  % (path, i + 1, word, table[word], tok), file=sys.stderr)
        if word not in table:
            order.append(word)
        table[word] = tok
    return table, order


def parse_isidchar(path):
    with open(path) as f:
        src = f.read()
    at = src.find(ISID_START)
    if at < 0:
        sys.exit("%s: no isIdChar table" % path)
    end = src.index("};", at)
    body = src[src.index("{", at) + 1:end]
    rows = []
    for chunk in body.split(","):
        chunk = re.sub(r"/\*.*?\*/", "", chunk, flags=re.S)
        chunk = chunk.strip()
        if chunk:
            rows.append(int(chunk))
    # 128, not 256: the table covers ASCII only. Every call site in tGetToken tests the 0x80 bit
    # first, except the duration-suffix check at :858, which indexes a byte that may be the high half
    # of a UTF-8 sequence and so reads past the array. The port does not inherit that read.
    if len(rows) != 128:
        sys.exit("%s: isIdChar has %d entries, want 128" % (path, len(rows)))
    return rows


def check_function_moved(path):
    """Warn if the scanner no longer starts where the port's line citations say it does."""
    with open(path) as f:
        for i, line in enumerate(f, 1):
            if line.startswith(FUNC_START):
                if i != 612:
                    print("%s: tGetToken is at line %d, not 612; re-read the port" % (path, i),
                          file=sys.stderr)
                return
    sys.exit("%s: no tGetToken" % path)


def emit(keywords, isid, src_path):
    names = sorted(set(list(keywords.values()) + NK_TOKENS))
    out = ['''// Code generated by gen/gen_token.py from TDengine's source/libs/parser/src/parTokenizer.c.
// DO NOT EDIT.

package par

import "strconv"

// Token is a SQL token type. The values are this package's own: TDengine assigns them in a header
// lemon generates from sql.y, which the source tree does not carry, and no token type is ever sent
// to a server or stored, so only the partition into "which word is which" has to match.
type Token uint16

const (
''']
    for n in names:
        out.append("\t%s Token = iota + 1 // %s\n" % (go_name(n), n))
    out.append(")\n\n")

    # Indexed by value, so element 0 is unused: the const block starts at iota + 1. A parse error and a
    # failing table test both want the C spelling, and 500 hand-typed names are how the golden frames
    # once picked up a wrong nibble that no test caught.
    out.append("// tokenName is each token's C spelling, indexed by value. Element 0 is a placeholder because the\n"
               "// enumeration starts at 1; a token is never zero in a real scan.\n")
    out.append("var tokenName = [...]string{\n")
    out.append('\t"",\n')
    for n in names:
        out.append('\t"%s", // %s\n' % (n, go_name(n)))
    out.append("}\n\n")

    out.append('''// String returns the C token name, so a mismatch says TK_NK_LP instead of a number.
func (t Token) String() string {
	if int(t) < len(tokenName) {
		if s := tokenName[t]; s != "" {
			return s
		}
	}
	return "Token(" + strconv.FormatUint(uint64(t), 10) + ")"
}

''')

    out.append("// keywordToken maps an upper-cased word to its token, which is keywordTable's content. A word\n"
               "// absent from it is TK_NK_ID: an identifier rather than a keyword, which is the whole answer the\n"
               "// insert parser needs.\n")
    out.append("var keywordToken = map[string]Token{\n")
    for word in sorted(keywords):
        out.append("\t%-26s %s,\n" % ('"%s":' % word, go_name(keywords[word])))
    out.append("}\n\n")

    out.append("// isIDChar is parTokenizer.c's isIdChar[], which covers ASCII only -- the high half is absent, not\n"
               "// zero. Every tGetToken call site tests the 0x80 bit before indexing; idChar is the guard the port\n"
               "// adds. Identical in 3.3.6.0 and 3.4.4.2, measured, so one table serves both generations.\n")
    out.append("var isIDChar = [128]bool{\n")
    for row in range(8):
        cells = " ".join("%s," % ("true" if v else "false") for v in isid[row * 16:(row + 1) * 16])
        out.append("\t%s // 0x%x\n" % (cells, row))
    out.append("}\n")
    return "".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default=DEFAULT_SRC)
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--dump", action="store_true", help="print the table instead of writing Go")
    args = ap.parse_args()

    tok = os.path.join(args.src, "source/libs/parser/src/parTokenizer.c")
    if not os.path.exists(tok):
        sys.exit("no parTokenizer.c under %s" % args.src)

    keywords, _ = parse_keywords(tok)
    isid = parse_isidchar(tok)
    check_function_moved(tok)

    if args.dump:
        for word in sorted(keywords):
            print("%s %s" % (word, keywords[word]))
        print("# %d keywords, %d identifier chars" % (len(keywords), sum(isid)))
        return

    os.makedirs(args.out, exist_ok=True)
    dest = os.path.join(args.out, "tokens_gen.go")
    with open(dest, "w") as f:
        f.write(emit(keywords, isid, tok))
    print("wrote %s (%d keywords, %d tokens)"
          % (dest, len(keywords), len(set(keywords.values()))))
    if shutil.which("gofmt"):
        subprocess.run(["gofmt", "-w", dest], check=False)


if __name__ == "__main__":
    main()
