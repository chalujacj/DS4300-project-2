CREATE TABLE top_10_states AS
SELECT Prscrbr_State_Abrvtn AS state,
       SUM(NULLIF(Tot_Clms, '')::BIGINT) AS total_claims
FROM part_d_prescribers
WHERE Prscrbr_State_Abrvtn IN (
    'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA',
    'HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
    'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
    'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC',
    'SD','TN','TX','UT','VT','VA','WA','WV','WI','WY'
)
GROUP BY Prscrbr_State_Abrvtn
ORDER BY total_claims DESC, state
LIMIT 10;

CREATE VIEW part_d_prescribers_top10 AS
SELECT p.*
FROM part_d_prescribers p
JOIN top_10_states t
    ON p.Prscrbr_State_Abrvtn = t.state;

SELECT * FROM top_10_states
ORDER BY total_claims DESC;

SELECT year, COUNT(*) AS row_count
FROM part_d_prescribers_top10
GROUP BY year
ORDER BY year;