-- =====================================================
-- Stored Procedure: sp_cleanse_address_data
-- Purpose: Standardize and cleanse address information
-- =====================================================

CREATE OR REPLACE PROCEDURE sp_cleanse_address_data(
    p_batch_id      IN NUMBER,
    p_status        OUT VARCHAR2,
    p_updated_count OUT NUMBER
) AS
    v_updated_count NUMBER := 0;
    v_temp_count    NUMBER;
    
BEGIN
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Starting Address Data Cleansing');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Batch ID: ' || p_batch_id);
    
    -- Step 1: Standardize state abbreviations
    DBMS_OUTPUT.PUT_LINE('Step 1: Standardizing state abbreviations...');
    UPDATE stg_customers
    SET state = CASE UPPER(TRIM(state))
        WHEN 'ALABAMA' THEN 'AL'
        WHEN 'ALASKA' THEN 'AK'
        WHEN 'ARIZONA' THEN 'AZ'
        WHEN 'ARKANSAS' THEN 'AR'
        WHEN 'CALIFORNIA' THEN 'CA'
        WHEN 'COLORADO' THEN 'CO'
        WHEN 'CONNECTICUT' THEN 'CT'
        WHEN 'DELAWARE' THEN 'DE'
        WHEN 'FLORIDA' THEN 'FL'
        WHEN 'GEORGIA' THEN 'GA'
        WHEN 'HAWAII' THEN 'HI'
        WHEN 'IDAHO' THEN 'ID'
        WHEN 'ILLINOIS' THEN 'IL'
        WHEN 'INDIANA' THEN 'IN'
        WHEN 'IOWA' THEN 'IA'
        WHEN 'KANSAS' THEN 'KS'
        WHEN 'KENTUCKY' THEN 'KY'
        WHEN 'LOUISIANA' THEN 'LA'
        WHEN 'MAINE' THEN 'ME'
        WHEN 'MARYLAND' THEN 'MD'
        WHEN 'MASSACHUSETTS' THEN 'MA'
        WHEN 'MICHIGAN' THEN 'MI'
        WHEN 'MINNESOTA' THEN 'MN'
        WHEN 'MISSISSIPPI' THEN 'MS'
        WHEN 'MISSOURI' THEN 'MO'
        WHEN 'MONTANA' THEN 'MT'
        WHEN 'NEBRASKA' THEN 'NE'
        WHEN 'NEVADA' THEN 'NV'
        WHEN 'NEW HAMPSHIRE' THEN 'NH'
        WHEN 'NEW JERSEY' THEN 'NJ'
        WHEN 'NEW MEXICO' THEN 'NM'
        WHEN 'NEW YORK' THEN 'NY'
        WHEN 'NORTH CAROLINA' THEN 'NC'
        WHEN 'NORTH DAKOTA' THEN 'ND'
        WHEN 'OHIO' THEN 'OH'
        WHEN 'OKLAHOMA' THEN 'OK'
        WHEN 'OREGON' THEN 'OR'
        WHEN 'PENNSYLVANIA' THEN 'PA'
        WHEN 'RHODE ISLAND' THEN 'RI'
        WHEN 'SOUTH CAROLINA' THEN 'SC'
        WHEN 'SOUTH DAKOTA' THEN 'SD'
        WHEN 'TENNESSEE' THEN 'TN'
        WHEN 'TEXAS' THEN 'TX'
        WHEN 'UTAH' THEN 'UT'
        WHEN 'VERMONT' THEN 'VT'
        WHEN 'VIRGINIA' THEN 'VA'
        WHEN 'WASHINGTON' THEN 'WA'
        WHEN 'WEST VIRGINIA' THEN 'WV'
        WHEN 'WISCONSIN' THEN 'WI'
        WHEN 'WYOMING' THEN 'WY'
        ELSE UPPER(TRIM(state))
    END,
    updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND state IS NOT NULL
    AND LENGTH(TRIM(state)) > 2;
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - States standardized: ' || v_temp_count);
    
    -- Step 2: Standardize street types
    DBMS_OUTPUT.PUT_LINE('Step 2: Standardizing street types...');
    UPDATE stg_customers
    SET address_line1 = REGEXP_REPLACE(
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                REGEXP_REPLACE(
                    REGEXP_REPLACE(address_line1, 
                        '(Street|St\.?|STREET)\s*$', 'St', 1, 0, 'i'),
                    '(Avenue|Ave\.?|AVENUE)\s*$', 'Ave', 1, 0, 'i'),
                '(Boulevard|Blvd\.?|BOULEVARD)\s*$', 'Blvd', 1, 0, 'i'),
            '(Road|Rd\.?|ROAD)\s*$', 'Rd', 1, 0, 'i'),
        '(Drive|Dr\.?|DRIVE)\s*$', 'Dr', 1, 0, 'i'),
    updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND address_line1 IS NOT NULL
    AND REGEXP_LIKE(address_line1, 
        '(Street|St\.?|Avenue|Ave\.?|Boulevard|Blvd\.?|Road|Rd\.?|Drive|Dr\.?)\s*$', 'i');
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - Street types standardized: ' || v_temp_count);
    
    -- Step 3: Remove extra spaces
    DBMS_OUTPUT.PUT_LINE('Step 3: Removing extra spaces...');
    UPDATE stg_customers
    SET address_line1 = TRIM(REGEXP_REPLACE(address_line1, '\s+', ' ')),
        address_line2 = TRIM(REGEXP_REPLACE(address_line2, '\s+', ' ')),
        city = TRIM(REGEXP_REPLACE(city, '\s+', ' ')),
        updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND (
        REGEXP_LIKE(address_line1, '\s{2,}') OR
        REGEXP_LIKE(address_line2, '\s{2,}') OR
        REGEXP_LIKE(city, '\s{2,}')
    );
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - Extra spaces removed: ' || v_temp_count);
    
    -- Step 4: Standardize zip codes (US format: 12345 or 12345-6789)
    DBMS_OUTPUT.PUT_LINE('Step 4: Standardizing zip codes...');
    UPDATE stg_customers
    SET zip_code = CASE
        WHEN LENGTH(REGEXP_REPLACE(zip_code, '[^0-9]', '')) = 9 THEN
            SUBSTR(REGEXP_REPLACE(zip_code, '[^0-9]', ''), 1, 5) || '-' ||
            SUBSTR(REGEXP_REPLACE(zip_code, '[^0-9]', ''), 6, 4)
        WHEN LENGTH(REGEXP_REPLACE(zip_code, '[^0-9]', '')) = 5 THEN
            REGEXP_REPLACE(zip_code, '[^0-9]', '')
        ELSE
            REGEXP_REPLACE(zip_code, '[^0-9-]', '')
    END,
    updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND zip_code IS NOT NULL
    AND REGEXP_LIKE(zip_code, '[^0-9-]');
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - Zip codes standardized: ' || v_temp_count);
    
    -- Step 5: Capitalize city names properly
    DBMS_OUTPUT.PUT_LINE('Step 5: Capitalizing city names...');
    UPDATE stg_customers
    SET city = INITCAP(TRIM(city)),
        updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND city IS NOT NULL
    AND city != INITCAP(TRIM(city));
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - City names capitalized: ' || v_temp_count);
    
    -- Step 6: Remove leading/trailing spaces from all address fields
    DBMS_OUTPUT.PUT_LINE('Step 6: Trimming all address fields...');
    UPDATE stg_customers
    SET address_line1 = TRIM(address_line1),
        address_line2 = TRIM(address_line2),
        city = TRIM(city),
        state = TRIM(state),
        zip_code = TRIM(zip_code),
        updated_date = SYSDATE
    WHERE batch_id = p_batch_id
    AND (
        address_line1 != TRIM(address_line1) OR
        address_line2 != TRIM(address_line2) OR
        city != TRIM(city) OR
        state != TRIM(state) OR
        zip_code != TRIM(zip_code)
    );
    
    v_temp_count := SQL%ROWCOUNT;
    v_updated_count := v_updated_count + v_temp_count;
    DBMS_OUTPUT.PUT_LINE('  - Fields trimmed: ' || v_temp_count);
    
    COMMIT;
    
    -- Set output parameters
    p_updated_count := v_updated_count;
    p_status := 'SUCCESS';
    
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Address Cleansing Complete');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Total Updates: ' || v_updated_count);
    
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        p_status := 'FAILED';
        p_updated_count := v_updated_count;
        
        DBMS_OUTPUT.PUT_LINE('ERROR: ' || SQLERRM);
        
        -- Log error
        INSERT INTO etl_error_log (
            error_id,
            error_date,
            process_name,
            error_message,
            error_stack,
            created_date
        ) VALUES (
            seq_etl_error.NEXTVAL,
            SYSDATE,
            'sp_cleanse_address_data',
            SUBSTR(SQLERRM, 1, 4000),
            SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
            SYSDATE
        );
        COMMIT;
        
        RAISE;
END sp_cleanse_address_data;
/
