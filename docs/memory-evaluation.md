# Memory evaluation set: check, confirm and use private questions

The [memory evaluation set](../evaluation/memory/README.md) asks what the archive really knows about past events. Its README describes the files and fields. This guide covers what you do with it.

The set is a **candidate** until you have confirmed every question. Run the commands from the project folder, in its Python environment.

## Check the set

```sh
python -m evaluation.memory_set check               # every check on both splits
python -m evaluation.memory_set check --confirmed   # also fails while a question is unconfirmed
python -m pytest -q tests/test_memory_set.py        # also loads the records into the test database
```

The tests need a [test database](../README.md#offline-verification).

After an edit, write the manifest again:

```sh
python -m evaluation.memory_set manifest
```

It first runs the other checks. If a file is missing or something is wrong, the command fails and `manifest.json` stays as it was.

## Review and confirm

Only you confirm. Agents may print the sheets, and must not tick them or run `confirm`.

1. Print a sheet for each split:

   ```sh
   mkdir -p data/exams
   python -m evaluation.memory_set review > data/exams/review-dev.md
   python -m evaluation.memory_set review --holdout > data/exams/review-holdout.md
   ```

2. Read each question next to the records of its event. Tick its box when all three are true:
   - The listed evidence is enough for the answer.
   - No other record of the event contradicts it.
   - Every wrong answer really is wrong.

3. Record the ticks, once per sheet:

   ```sh
   python -m evaluation.memory_set confirm data/exams/review-dev.md
   ```

   It runs in a terminal only and asks you to type how many questions you ticked. You can tick the rest later and run it again.

A confirmation belongs to the exact question, scope and records. If one of them changes, the check fails until you confirm the question again or remove its line from `confirmations.json`.

## Keep the holdout for final measurements

Do not use the holdout to debug, tune or choose between variants. If its questions or answers were used that way, replace them.

The check looks for the same record, name, number or sentence in both splits, also when a sentence is in a message in one and in a screenshot in the other. It cannot find an event that is told in other words, a misread screenshot, or a repeated sentence with fewer than 16 letters or 6 Chinese characters. Look for those when you review.

## Use private questions

Questions about real records stay on this Mac in `data/exams/memory/`, which git ignores. The folder has the same `dev` and `holdout` folders as the public set, each with a `questions.json` and event files. List names under `entities`, because only capitalised names are found automatically.

```sh
python -m evaluation.memory_set private
```

It runs the same checks, without the limits on size and categories.

| Where | What it shows |
|---|---|
| On screen | Counts of questions, events, records and problems, the number of questions per category and split, and a list of anonymous ids |
| `report.txt` in the same folder | Which question or event an id stands for, its split, category and group, and what is wrong with it |

The ids are made with a random key that is kept in the folder. **The key, the report and the questions must not leave this Mac.** If the folder is missing or something unexpected happens, the command prints only the type of the error.

A private set is checked against its own event files, not against the live archive.
