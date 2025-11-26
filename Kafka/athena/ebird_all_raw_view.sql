CREATE OR REPLACE VIEW ebird_all_raw AS
SELECT
    subid,
    lng,
    locname,
    obsdt,
    comname,
    sciname,
    howmany,
    lat,
    year,
    month,
    day,
    'CA' AS country
FROM ebird_ca_raw

UNION ALL

SELECT
    subid,
    lng,
    locname,
    obsdt,
    comname,
    sciname,
    howmany,
    lat,
    year,
    month,
    day,
    'US' AS country
FROM ebird_us_raw;
