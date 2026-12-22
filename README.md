# Phase 4 coursework CI

This private snapshot runs Ruff and the prompt schema, grounding and guardrail unit tests on push.
The CSV is a minimal ten-row fixture from the source-derived Phase 4.2 cohort. It includes only the six fields read by the prompt script. The original dataset in the coursework folder contains 9,000 rows.

CI runs offline. Live Azure test evidence is stored in the coursework evidence folder.
