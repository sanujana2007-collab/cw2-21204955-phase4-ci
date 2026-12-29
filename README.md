# Phase 4 code checks

GitHub Actions runs two checks when you push to this repository.

- **Python code check.** Ruff looks for import and syntax errors and undefined names.
- **Unit tests.** The tests check the JSON format, confirm that summary claims match the supplied product records, and check how the script handles allowed and blocked content.

Open **Actions → Evaluate Phase 4** to see the result for a commit. The checks run without calling Azure. Results from the live Azure Content Safety tests are in the coursework evidence folder.

## Product records used in the tests

The [test CSV](data/raw/consumer_electronics_sales_data.csv) has ten records selected for Phase 4.2. It contains the six fields the summary script reads. The original Kaggle dataset in the coursework folder has 9,000 rows.
