-- Локальна заміна навчальної БД: джерело olympic_dataset і схема студента для результатів.
CREATE DATABASE IF NOT EXISTS olympic_dataset;
CREATE DATABASE IF NOT EXISTS svitlana_moiseyenko;

GRANT ALL PRIVILEGES ON olympic_dataset.* TO 'spark'@'%';
GRANT ALL PRIVILEGES ON svitlana_moiseyenko.* TO 'spark'@'%';
