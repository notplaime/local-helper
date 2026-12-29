-- 037: which record versions a model was given when it wrote a screen description, or the summary of an hour or a day
-- (local_helper/lineage.py, docs/lineage.md). Written in the same statement as the text, never filled in afterwards.
-- NULL: written before this column existed. That means unknown. It never means that the one record named by the row was the only one.
-- inputs.at repeats described_at or summarized_at. A program that does not know this column changes the time and keeps the old inputs, so the two
-- differ, and the inputs count as unknown (describe.recorded).
-- Both tables can be cleared and rebuilt. The views in public_visible keep their columns and do not show this one: code that reads the table and
-- the view names its columns. A migration that makes these views again must leave it out.
ALTER TABLE screen_descriptions ADD COLUMN inputs jsonb;
ALTER TABLE screen_summaries    ADD COLUMN inputs jsonb;
