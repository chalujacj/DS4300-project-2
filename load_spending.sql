BEGIN;

CREATE TABLE part_d_spending (
    Brnd_Name TEXT,
    Gnrc_Name TEXT,
    Tot_Mftr TEXT,
    Mftr_Name TEXT,

    Tot_Spndng_2020 TEXT,
    Tot_Dsg_Unts_2020 TEXT,
    Tot_Clms_2020 TEXT,
    Tot_Benes_2020 TEXT,
    Avg_Spnd_Per_Dsg_Unt_Wghtd_2020 TEXT,
    Avg_Spnd_Per_Clm_2020 TEXT,
    Avg_Spnd_Per_Bene_2020 TEXT,
    Outlier_Flag_2020 TEXT,

    Tot_Spndng_2021 TEXT,
    Tot_Dsg_Unts_2021 TEXT,
    Tot_Clms_2021 TEXT,
    Tot_Benes_2021 TEXT,
    Avg_Spnd_Per_Dsg_Unt_Wghtd_2021 TEXT,
    Avg_Spnd_Per_Clm_2021 TEXT,
    Avg_Spnd_Per_Bene_2021 TEXT,
    Outlier_Flag_2021 TEXT,

    Tot_Spndng_2022 TEXT,
    Tot_Dsg_Unts_2022 TEXT,
    Tot_Clms_2022 TEXT,
    Tot_Benes_2022 TEXT,
    Avg_Spnd_Per_Dsg_Unt_Wghtd_2022 TEXT,
    Avg_Spnd_Per_Clm_2022 TEXT,
    Avg_Spnd_Per_Bene_2022 TEXT,
    Outlier_Flag_2022 TEXT,

    Tot_Spndng_2023 TEXT,
    Tot_Dsg_Unts_2023 TEXT,
    Tot_Clms_2023 TEXT,
    Tot_Benes_2023 TEXT,
    Avg_Spnd_Per_Dsg_Unt_Wghtd_2023 TEXT,
    Avg_Spnd_Per_Clm_2023 TEXT,
    Avg_Spnd_Per_Bene_2023 TEXT,
    Outlier_Flag_2023 TEXT,

    Tot_Spndng_2024 TEXT,
    Tot_Dsg_Unts_2024 TEXT,
    Tot_Clms_2024 TEXT,
    Tot_Benes_2024 TEXT,
    Avg_Spnd_Per_Dsg_Unt_Wghtd_2024 TEXT,
    Avg_Spnd_Per_Clm_2024 TEXT,
    Avg_Spnd_Per_Bene_2024 TEXT,
    Outlier_Flag_2024 TEXT,

    Chg_Avg_Spnd_Per_Dsg_Unt_23_24 TEXT,
    CAGR_Avg_Spnd_Per_Dsg_Unt_20_24 TEXT
);

COPY part_d_spending
FROM '/datasets/spending/Medicare_Part_D_Spending_by_Drug_2024.csv'
WITH (FORMAT CSV, HEADER TRUE);

COMMIT;

SELECT COUNT(*) AS baseline_count
FROM part_d_spending;