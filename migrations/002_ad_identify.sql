-- ============================================================
-- AdMute Hybrid — One way to address an ad: its recording number
-- Migration 002
--
-- Every ad in the vault came from a recording, and that
-- recording's id is the number shown in the Recordings tab and
-- the Workbench.  From here on it is the ONLY identifier:
-- ads are named "Ad #66", the Control screen says "Ad #66",
-- the mute log says "Ad #66", and the terminal log says
-- "Ad #66" — because every one of them reads ads.name.
--
-- This renames the ads that were auto-named at ingest
-- ("Unknown Ad 7470", "Prime Video Ad 1234" — the last four
-- digits of a timestamp, which matched nothing in the UI).
-- A name you typed yourself is left exactly as it is.
-- ============================================================

BEGIN;

UPDATE ads
SET    name = 'Ad #' || (SELECT MIN(r.id) FROM recordings r WHERE r.ad_id = ads.id)
WHERE  EXISTS (SELECT 1 FROM recordings r WHERE r.ad_id = ads.id)
  AND (name GLOB '* Ad [0-9][0-9][0-9][0-9]'      -- "Prime Video Ad 1234"
    OR name GLOB 'Unknown Ad [0-9][0-9][0-9][0-9]'
    OR name IS NULL
    OR TRIM(name) = '');

-- Mute history keeps a copy of the name as it was at mute time, so
-- old rows still read "Unknown Ad 7470".  Bring them in line too —
-- the app falls back to this copy when a recording has been deleted.
UPDATE mute_log
SET    ad_name_snapshot = (SELECT a.name FROM ads a WHERE a.id = mute_log.ad_id)
WHERE  ad_id IS NOT NULL
  AND  EXISTS (SELECT 1 FROM ads a
               WHERE a.id = mute_log.ad_id AND a.name GLOB 'Ad #[0-9]*');

INSERT OR IGNORE INTO schema_version (version, description)
VALUES (2, 'ads addressed by recording number');

COMMIT;
