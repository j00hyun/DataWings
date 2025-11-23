CREATE DATABASE IF NOT EXISTS ebird;

CREATE EXTERNAL TABLE IF NOT EXISTS ebird.raw (
    subId            string,
    locName          string,
    lat              double,
    lng              double,
    obsDt            string,
    comName          string,
    sciName          string,
    howMany          int
)
PARTITIONED BY (
    year string,
    month string,
    day string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://cmpt732-datawings-project/real-time/CA/ebird.ca.raw/';

MSCK REPAIR TABLE ebird.raw;


