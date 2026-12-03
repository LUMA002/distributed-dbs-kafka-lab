-- Check current tables
SELECT * FROM referral_accounts ORDER BY id;
SELECT * FROM sync_checkpoints;

-- INSERT batch 1 (initial 5 accounts -> spreads across all 3 Kafka partitions)
INSERT INTO referral_accounts (referral_code, user_name, invited_count, bonus_balance, tier, updated_at)
VALUES
    ('COFFEE-BOSS-42', 'AlexCoffee', 0, 100.00, 'Novice', NOW()),
    ('MEME-LORD-01', 'DariaMemes', 2, 350.00, 'Hustler', NOW()),
    ('BUG-HUNTER-99', 'MaxDebug', 4, 520.50, 'Hustler', NOW()),
    ('NIGHT-CODER-7', 'OlenaNight', 1, 150.00, 'Novice', NOW()),
    ('KAFKA-FAN-10', 'TarasStream', 7, 980.00, 'Ambassador', NOW());

-- INSERT batch 2 (extra accounts for additional INSERT demo)
INSERT INTO referral_accounts (referral_code, user_name, invited_count, bonus_balance, tier, updated_at)
VALUES
    ('SQL-WIZARD-18', 'IhorQuery', 0, 50.00, 'Novice', NOW()),
    ('DOCKER-WHALE-3', 'SofiaBox', 3, 420.00, 'Hustler', NOW()),
    ('MONGO-DOC-88', 'BohdanJson', 6, 810.25, 'Ambassador', NOW());

-- UPDATE 1 (single account promotion -> Ambassador)
UPDATE referral_accounts
SET
    invited_count = invited_count + 5,
    bonus_balance = bonus_balance + 500.00,
    tier = 'Ambassador',
    updated_at = NOW()
WHERE referral_code = 'COFFEE-BOSS-42';

-- UPDATE 2 (second update on the same account -> PyramidKing)
UPDATE referral_accounts
SET
    invited_count = invited_count + 10,
    bonus_balance = bonus_balance + 1250.00,
    tier = 'PyramidKing',
    updated_at = NOW()
WHERE referral_code = 'COFFEE-BOSS-42';

-- UPDATE 3 (bulk update: several accounts share the exact same updated_at)
UPDATE referral_accounts
SET
    invited_count = invited_count + 3,
    bonus_balance = bonus_balance + 300.00,
    tier = 'Ambassador',
    updated_at = NOW()
WHERE referral_code IN ('MEME-LORD-01', 'BUG-HUNTER-99', 'NIGHT-CODER-7');

-- UPDATE 4 (bonus payout + tier upgrade for another participant)
UPDATE referral_accounts
SET
    invited_count = invited_count + 8,
    bonus_balance = bonus_balance + 1100.00,
    tier = 'PyramidKing',
    updated_at = NOW()
WHERE referral_code = 'KAFKA-FAN-10';
