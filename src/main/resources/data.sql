INSERT INTO tenants (name, created_at) VALUES
    ('Acme Corp',          TIMESTAMP WITH TIME ZONE '2024-01-05 09:00:00+00'),
    ('Globex Corporation', TIMESTAMP WITH TIME ZONE '2024-01-18 10:30:00+00'),
    ('Initech',            TIMESTAMP WITH TIME ZONE '2024-02-02 11:15:00+00'),
    ('Umbrella Inc',       TIMESTAMP WITH TIME ZONE '2024-02-20 08:45:00+00'),
    ('Hooli',              TIMESTAMP WITH TIME ZONE '2024-03-07 14:00:00+00'),
    ('Stark Industries',   TIMESTAMP WITH TIME ZONE '2024-03-25 16:20:00+00'),
    ('Wayne Enterprises',  TIMESTAMP WITH TIME ZONE '2024-04-12 07:50:00+00'),
    ('Wonka Industries',   TIMESTAMP WITH TIME ZONE '2024-05-01 12:00:00+00'),
    ('Cyberdyne Systems',  TIMESTAMP WITH TIME ZONE '2024-05-19 13:35:00+00'),
    ('Soylent Corp',       TIMESTAMP WITH TIME ZONE '2024-06-03 09:10:00+00'),
    ('Tyrell Corporation', TIMESTAMP WITH TIME ZONE '2024-06-21 15:25:00+00'),
    ('Pied Piper',         TIMESTAMP WITH TIME ZONE '2024-07-09 10:05:00+00'),
    ('Massive Dynamic',    TIMESTAMP WITH TIME ZONE '2024-08-14 18:40:00+00'),
    ('Oscorp',             TIMESTAMP WITH TIME ZONE '2024-09-02 06:30:00+00'),
    ('Vandelay Industries',TIMESTAMP WITH TIME ZONE '2024-10-11 17:55:00+00');

INSERT INTO users (tenant_id, username, email, created_at, updated_at) VALUES
    (1, 'alice1', 'alice1@tenant1.example.com', TIMESTAMP WITH TIME ZONE '2024-01-01 09:00:00+00', TIMESTAMP WITH TIME ZONE '2024-01-01 09:00:00+00'),
    (1, 'bob1', 'bob1@tenant1.example.com', TIMESTAMP WITH TIME ZONE '2024-02-02 09:01:00+00', TIMESTAMP WITH TIME ZONE '2024-02-02 09:01:00+00'),
    (2, 'carol2', 'carol2@tenant2.example.com', TIMESTAMP WITH TIME ZONE '2024-03-03 09:02:00+00', TIMESTAMP WITH TIME ZONE '2024-03-03 09:02:00+00'),
    (2, 'dave2', 'dave2@tenant2.example.com', TIMESTAMP WITH TIME ZONE '2024-04-04 09:03:00+00', TIMESTAMP WITH TIME ZONE '2024-04-04 09:03:00+00'),
    (3, 'eve3', 'eve3@tenant3.example.com', TIMESTAMP WITH TIME ZONE '2024-05-05 09:04:00+00', TIMESTAMP WITH TIME ZONE '2024-05-05 09:04:00+00'),
    (3, 'frank3', 'frank3@tenant3.example.com', TIMESTAMP WITH TIME ZONE '2024-06-06 09:05:00+00', TIMESTAMP WITH TIME ZONE '2024-06-06 09:05:00+00'),
    (4, 'grace4', 'grace4@tenant4.example.com', TIMESTAMP WITH TIME ZONE '2024-07-07 09:06:00+00', TIMESTAMP WITH TIME ZONE '2024-07-07 09:06:00+00'),
    (4, 'heidi4', 'heidi4@tenant4.example.com', TIMESTAMP WITH TIME ZONE '2024-08-08 09:07:00+00', TIMESTAMP WITH TIME ZONE '2024-08-08 09:07:00+00'),
    (5, 'ivan5', 'ivan5@tenant5.example.com', TIMESTAMP WITH TIME ZONE '2024-09-09 09:08:00+00', TIMESTAMP WITH TIME ZONE '2024-09-09 09:08:00+00'),
    (5, 'judy5', 'judy5@tenant5.example.com', TIMESTAMP WITH TIME ZONE '2024-10-10 09:09:00+00', TIMESTAMP WITH TIME ZONE '2024-10-10 09:09:00+00'),
    (6, 'mallory6', 'mallory6@tenant6.example.com', TIMESTAMP WITH TIME ZONE '2024-11-11 09:10:00+00', TIMESTAMP WITH TIME ZONE '2024-11-11 09:10:00+00'),
    (6, 'niaj6', 'niaj6@tenant6.example.com', TIMESTAMP WITH TIME ZONE '2024-12-12 09:11:00+00', TIMESTAMP WITH TIME ZONE '2024-12-12 09:11:00+00'),
    (7, 'olivia7', 'olivia7@tenant7.example.com', TIMESTAMP WITH TIME ZONE '2024-01-13 09:12:00+00', TIMESTAMP WITH TIME ZONE '2024-01-13 09:12:00+00'),
    (7, 'peggy7', 'peggy7@tenant7.example.com', TIMESTAMP WITH TIME ZONE '2024-02-14 09:13:00+00', TIMESTAMP WITH TIME ZONE '2024-02-14 09:13:00+00'),
    (8, 'rupert8', 'rupert8@tenant8.example.com', TIMESTAMP WITH TIME ZONE '2024-03-15 09:14:00+00', TIMESTAMP WITH TIME ZONE '2024-03-15 09:14:00+00'),
    (8, 'sybil8', 'sybil8@tenant8.example.com', TIMESTAMP WITH TIME ZONE '2024-04-16 09:15:00+00', TIMESTAMP WITH TIME ZONE '2024-04-16 09:15:00+00'),
    (9, 'trent9', 'trent9@tenant9.example.com', TIMESTAMP WITH TIME ZONE '2024-05-17 09:16:00+00', TIMESTAMP WITH TIME ZONE '2024-05-17 09:16:00+00'),
    (9, 'victor9', 'victor9@tenant9.example.com', TIMESTAMP WITH TIME ZONE '2024-06-18 09:17:00+00', TIMESTAMP WITH TIME ZONE '2024-06-18 09:17:00+00'),
    (10, 'wendy10', 'wendy10@tenant10.example.com', TIMESTAMP WITH TIME ZONE '2024-07-19 09:18:00+00', TIMESTAMP WITH TIME ZONE '2024-07-19 09:18:00+00'),
    (10, 'zoe10', 'zoe10@tenant10.example.com', TIMESTAMP WITH TIME ZONE '2024-08-20 09:19:00+00', TIMESTAMP WITH TIME ZONE '2024-08-20 09:19:00+00'),
    (11, 'aaron11', 'aaron11@tenant11.example.com', TIMESTAMP WITH TIME ZONE '2024-09-21 09:20:00+00', TIMESTAMP WITH TIME ZONE '2024-09-21 09:20:00+00'),
    (11, 'bella11', 'bella11@tenant11.example.com', TIMESTAMP WITH TIME ZONE '2024-10-22 09:21:00+00', TIMESTAMP WITH TIME ZONE '2024-10-22 09:21:00+00'),
    (12, 'chris12', 'chris12@tenant12.example.com', TIMESTAMP WITH TIME ZONE '2024-11-23 09:22:00+00', TIMESTAMP WITH TIME ZONE '2024-11-23 09:22:00+00'),
    (12, 'diana12', 'diana12@tenant12.example.com', TIMESTAMP WITH TIME ZONE '2024-12-24 09:23:00+00', TIMESTAMP WITH TIME ZONE '2024-12-24 09:23:00+00'),
    (13, 'ethan13', 'ethan13@tenant13.example.com', TIMESTAMP WITH TIME ZONE '2024-01-25 09:24:00+00', TIMESTAMP WITH TIME ZONE '2024-01-25 09:24:00+00'),
    (13, 'fiona13', 'fiona13@tenant13.example.com', TIMESTAMP WITH TIME ZONE '2024-02-26 09:25:00+00', TIMESTAMP WITH TIME ZONE '2024-02-26 09:25:00+00'),
    (14, 'george14', 'george14@tenant14.example.com', TIMESTAMP WITH TIME ZONE '2024-03-27 09:26:00+00', TIMESTAMP WITH TIME ZONE '2024-03-27 09:26:00+00'),
    (14, 'hannah14', 'hannah14@tenant14.example.com', TIMESTAMP WITH TIME ZONE '2024-04-01 09:27:00+00', TIMESTAMP WITH TIME ZONE '2024-04-01 09:27:00+00'),
    (15, 'isaac15', 'isaac15@tenant15.example.com', TIMESTAMP WITH TIME ZONE '2024-05-02 09:28:00+00', TIMESTAMP WITH TIME ZONE '2024-05-02 09:28:00+00'),
    (15, 'julia15', 'julia15@tenant15.example.com', TIMESTAMP WITH TIME ZONE '2024-06-03 09:29:00+00', TIMESTAMP WITH TIME ZONE '2024-06-03 09:29:00+00');

-- Randomly generate additional users for each tenant to simulate a larger dataset
INSERT INTO users (tenant_id, username, email, created_at, updated_at)
SELECT
    MOD(x - 1, 15) + 1,
    'user' || x,
    'user' || x || '@example.com',
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
FROM SYSTEM_RANGE(1, 2000);
