USE DS_CA2;

DROP TABLE IF EXISTS Has_option;
DROP TABLE IF EXISTS Has_services;
DROP TABLE IF EXISTS menu;
DROP TABLE IF EXISTS namayandegi;
DROP TABLE IF EXISTS services;
DROP TABLE IF EXISTS options;
DROP TABLE IF EXISTS restaurant;
DROP TABLE IF EXISTS zomato;

-- Raw staging table
CREATE TABLE zomato (
    address             TEXT,
    name                VARCHAR(255),
    online_order        VARCHAR(10),
    book_table          VARCHAR(10),
    rate                VARCHAR(20),
    votes               VARCHAR(20),
    phone               TEXT,
    location            VARCHAR(255),
    rest_type           TEXT,
    cuisines            TEXT,
    approx_cost_for_two TEXT,
    menu_item           TEXT,
    listed_in_type      VARCHAR(255),
    listed_in_city      VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Core entity
CREATE TABLE restaurant (
    restaurant_id INT AUTO_INCREMENT PRIMARY KEY,
    name          VARCHAR(255) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Combination of service-related attributes
CREATE TABLE options (
    option_id    INT AUTO_INCREMENT PRIMARY KEY,
    cuisines     VARCHAR(255) NOT NULL,
    online_order VARCHAR(10)  NOT NULL,
    book_table   VARCHAR(10)  NOT NULL,
    rest_type    VARCHAR(255) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Listing type such as Buffet / Cafes / Delivery / ...
CREATE TABLE services (
    service_id INT AUTO_INCREMENT PRIMARY KEY,
    type       VARCHAR(100) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Branch / outlet level table
CREATE TABLE namayandegi (
    branch_id     INT AUTO_INCREMENT PRIMARY KEY,
    restaurant_id INT NOT NULL,
    location      VARCHAR(255),
    city          VARCHAR(255),
    address       VARCHAR(512) NOT NULL,
    phone         VARCHAR(255),
    votes         INT,
    rate          DECIMAL(3,1),
    approx_cost   INT,
    CONSTRAINT fk_namayandegi_restaurant
        FOREIGN KEY (restaurant_id)
        REFERENCES restaurant(restaurant_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Menu kept at restaurant level
CREATE TABLE menu (
    menu_id       INT AUTO_INCREMENT PRIMARY KEY,
    restaurant_id INT NOT NULL,
    foods         TEXT NOT NULL,
    CONSTRAINT fk_menu_restaurant
        FOREIGN KEY (restaurant_id)
        REFERENCES restaurant(restaurant_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE Has_services (
    branch_id   INT NOT NULL,
    service_id  INT NOT NULL,
    PRIMARY KEY (branch_id, service_id),
    CONSTRAINT fk_has_services_branch
        FOREIGN KEY (branch_id)
        REFERENCES namayandegi(branch_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE,
    CONSTRAINT fk_has_services_service
        FOREIGN KEY (service_id)
        REFERENCES services(service_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE Has_option (
    branch_id  INT NOT NULL,
    option_id  INT NOT NULL,
    PRIMARY KEY (branch_id, option_id),
    CONSTRAINT fk_has_option_branch
        FOREIGN KEY (branch_id)
        REFERENCES namayandegi(branch_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE,
    CONSTRAINT fk_has_option_option
        FOREIGN KEY (option_id)
        REFERENCES options(option_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;