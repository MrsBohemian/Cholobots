# manualparse fixtures

Test data for `tools/manualparse`. Nothing here is a manufacturer PDF or a rendered page image, and neither may ever be added.

## `lchp108/`

Extracted from Arrow's Owner's Manual and Assembly Guide for the LCHP108 10x8 steel shed, for tests only.

- `p006.json`, `p007.json`: PDF pages 6 and 7, the hardware list and the parts list (the parts list spans both pages).
- `p018.json`: PDF page 18, where step 5 (Wall Panels) starts.
- `golden.json`: the hand-made answer key (a `Draft`) for the live evaluation, read from the PDF text: the 12 manual steps with PDF page ranges, 30 part entries and 15 hardware entries with the printed quantities. The story expected 20 parts and 13 hardware; the printed lists show more, so the golden follows the PDF and says so in its `open_questions`. Per-step part quantities are not recorded.

The page files are written, unmodified, by the package's own tool, run from an empty directory outside the repo with the manual's path as an argument:

```bash
python -I -c 'import sys; sys.path.insert(0, "<repo>"); from tools.manualparse.__main__ import main; raise SystemExit(main(sys.argv[1:]))' dump <manual.pdf> --page 6 --out tests/fixtures/manualparse/lchp108
```

Page numbers are 1-based PDF pages, not the codes printed on the pages.
