BEGIN;

ALTER TABLE part_d_prescribers
ALTER COLUMN year SET DEFAULT 2020;

COPY part_d_prescribers (
    Prscrbr_NPI,
    Prscrbr_Last_Org_Name,
    Prscrbr_First_Name,
    Prscrbr_City,
    Prscrbr_State_Abrvtn,
    Prscrbr_State_FIPS,
    Prscrbr_Type,
    Prscrbr_Type_Src,
    Brnd_Name,
    Gnrc_Name,
    Tot_Clms,
    Tot_30day_Fills,
    Tot_Day_Suply,
    Tot_Drug_Cst,
    Tot_Benes,
    GE65_Sprsn_Flag,
    GE65_Tot_Clms,
    GE65_Tot_30day_Fills,
    GE65_Tot_Drug_Cst,
    GE65_Tot_Day_Suply,
    GE65_Bene_Sprsn_Flag,
    GE65_Tot_Benes
)
FROM '/datasets/prescribers/Medicare_Part_D_Prescribers_by_Provider_and_Drug_2020.csv'
WITH (FORMAT CSV, HEADER TRUE, ENCODING 'WIN1252');

COMMIT;