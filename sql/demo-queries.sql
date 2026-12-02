SELECT * FROM referral_accounts ORDER BY id;
SELECT * FROM sync_checkpoints;

INSERT INTO referral_accounts (referral_code, user_name, invited_count, bonus_balance, tier, updated_at)
VALUES
    ('COFFEE-BOSS-42', 'AlexCoffee', 0, 100.00, 'Novice', NOW()),
    ('MEME-LORD-01', 'DariaMemes', 2, 350.00, 'Hustler', NOW());

UPDATE referral_accounts
SET
    invited_count = invited_count + 5,
    bonus_balance = bonus_balance + 500.00,
    tier = 'Ambassador',
    updated_at = NOW()
WHERE referral_code = 'COFFEE-BOSS-42';