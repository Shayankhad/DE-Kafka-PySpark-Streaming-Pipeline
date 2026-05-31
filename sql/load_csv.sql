USE DS_CA2;

SET GLOBAL local_infile = 1;

TRUNCATE TABLE zomato;

LOAD DATA LOCAL INFILE './data/zomato.csv'
INTO TABLE zomato
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(address, name, online_order, book_table, rate, votes, phone, location, rest_type, cuisines, approx_cost_for_two, menu_item, listed_in_type, listed_in_city);

SELECT COUNT(*) AS total_loaded_rows
FROM zomato;