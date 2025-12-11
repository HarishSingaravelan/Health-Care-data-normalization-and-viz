# Healthcare Data Normalization and Visualization

## Description

This project involves **normalizing a raw healthcare Excel dataset** into a structured, relational format using **PySpark** and visualizing insights using **Tableau**. The goal is to convert the denormalized data into **11 well-structured tables** based on a provided ERD, store them with appropriate primary and foreign key constraints, and generate **interactive dashboards** for better decision-making.

The project includes:
- Data cleaning and normalization using PySpark.
- Connecting the tables to **Tableau** for interactive visualizations.


## Installation

1. Clone this repository:
   ```bash
   git clone git@git.rc.rit.edu:s25-dsci-644-harish/project-3.git
   cd project-3
   ```
2. Install required packages:
    ```bash
    pip install pyspark
    ```

3. Run the program
    ```
    cd src
    python main.py
    ```
    The script will generate 11 normalized tables

## Tableau Dashboard
![alt text](image.png)

## Expected Output for Each CSV File (First 5 Rows)

1.dim_billing
| patient_id | patient_first_name | patient_last_name | patient_date_of_birth | patient_gender | patient_address_line1 | patient_address_line2 | patient_city     | patient_state | patient_zip | patient_phone        | patient_email           | patient_status |
|------------|--------------------|-------------------|------------------------|----------------|------------------------|------------------------|------------------|---------------|-------------|------------------------|--------------------------|----------------|
| 004225ee   | Danny              | Martinez          | 1969-03-23             | M              | 782 Ariel Crossroad    | NULL                   | New Kathryn      | ME            | 40116       | 728-527-7039           | keithstevens@example.com | Active         |
| 00f1e1d8   | Andrea             | Sanders           | 1940-11-13             | F              | 793 Lindsey Cape       | NULL                   | West Cathy       | IA            | 916         | (372)880-8785x4982     | salazarvanessa@example.com | Active         |
| 0166957f   | Melissa            | Jacobs            | 1961-03-13             | F              | 042 Williams Ferry     | NULL                   | Kristiefurt      | AL            | 40180       | 705-873-6957           | rclark@example.com       | Active         |
| 0187df11   | Edward             | Lee               | 1993-12-14             | F              | 37056 Brennan Orchard  | Apt. 820               | Howardport       | FL            | 98458       | 001-474-952-0484x     | lewislisa@example.com    | Active         |
| 01eb7c1a   | John               | Rivera            | 1942-08-12             | M              | 271 Brad Creek         | NULL                   | Brandonborough   | OK            | 38228       | 559-203-7249           | coxmatthew@example.com   | Active         |



2.dim_insurance

| insurance_id | patient_id | insurance_payer_name     | insurance_policy_number | insurance_group_number | insurance_plan_type |
|--------------|------------|---------------------------|--------------------------|-------------------------|----------------------|
| 0991bd8f     | 004225ee   | Taylor-Allen              | accb93ee-151             | 69b120d7               | Medicaid             |
| 76beae33     | 00f1e1d8   | Washington, Johnson and Co| 634dff8f-6d0             | a546c2e8               | HMO                  |
| aecad294     | 0166957f   | Page and Sons             | ecb2fb80-9c4             | 6290dceb               | Medicaid             |
| a28daab0     | 0187df11   | Page and Sons             | ee2a5d2a-694             | 42b59b5d               | PPO                  |
| 7f843dc8     | 01eb7c1a   | Taylor-Allen              | f1127180-a69             | 3585abd5               | HMO                  |

3.dim_billing
| billing_id | insurance_id | billing_total_charge | billing_amount_paid | billing_date           | billing_payment_status |
|------------|--------------|-----------------------|----------------------|-------------------------|-------------------------|
| 00d34647   | 44943591     | 2082.83               | 1951.18              | 2025-01-12 04:45:00     | Pending                 |
| 0125eea6   | b39a3c60     | 1737.06               | 1709.94              | 2024-06-24 13:47:00     | Paid                    |
| 014121a4   | fe5291ad     | 2762.42               | 2573.88              | 2025-02-10 02:15:00     | Paid                    |
| 01808a3e   | 6b8b15eb     | 4799.57               | 4389.90              | 2024-03-28 02:33:00     | Pending                 |
| 01a36f3f   | ca41f820     | 2225.12               | 1595.93              | 2024-08-17 16:11:00     | Pending                 |

4.dim_provider
| provider_id | doctor_name  | doctor_title | doctor_department         |
|-------------|--------------|--------------|----------------------------|
| 1           | Angela Boone | DO           | Quantity surveyor          |
| 2           | William Ross | MD           | Colour technologist        |
| 3           | Mike Berry   | DO           | Quantity surveyor          |
| 4           | Paul Huang   | NP           | Colour technologist        |
| 5           | Linda Olson  | MD           | Pharmacist, community      |

5.dim_location
| location_id | clinic_name                 | room_number |
|-------------|-----------------------------|-------------|
| 0           | Johnson, Alvarez ...        | 934         |
| 1           | Johnson, Alvarez ...        | 696         |
| 2           | Downs, Morgan and...        | 182         |
| 3           | Downs, Morgan and...        | 925         |
| 4           | Wilson-Smith                | 240         |

6.dim_primaryDiagnosis

| primary_diagnosis_id | primary_diagnosis_code | primary_diagnosis_desc     |
|----------------------|-------------------------|-----------------------------|
| 1                    | D24eaa2                 | Pick my reason im...        |
| 2                    | D6dab72                 | Collection nation...        |
| 3                    | D75c1d7                 | Town pattern wind...        |
| 4                    | D78f47b                 | Experience behind...        |
| 5                    | D1f0b91                 | Seat project rate...        |

7.dim_secondaryDiagnosis
| secondary_diagnosis_id | secondary_diagnosis_code | secondary_diagnosis_desc   |
|------------------------|---------------------------|-----------------------------|
| 1                      | D24eaa2                   | Pick my reason im...        |
| 2                      | D6dab72                   | Collection nation...        |
| 3                      | D75c1d7                   | Town pattern wind...        |
| 4                      | D78f47b                   | Experience behind...        |
| 5                      | D1f0b91                   | Seat project rate...        |

8.dim_treatment
| treatment_id | treatment_code | treatment_desc            |
|--------------|----------------|----------------------------|
| 1            | Tfdd34e        | Strong bad from c...       |
| 2            | Te761b4        | Color raise they.          |
| 3            | T1f1016        | Early tend serve ...       |
| 4            | T8ac728        | Air why manage sh...       |
| 5            | Te2970f        | Approach brother ...       |

9.dim_prescripiton
| prescription_id | prescription_drug_name | prescription_dosage | prescription_frequency | prescription_duration_days |
|-----------------|------------------------|----------------------|-------------------------|-----------------------------|
| 7f2a75ec        | national trouble        | 860mg               | Three times daily       | 26.0                        |
| cebb95c2        | national trouble        | 452mg               | Three times daily       | 45.0                        |
| 9bc55eb7        | national trouble        | 675mg               | Once daily              | 34.0                        |
| 09373a37        | school program          | 69mg                | Twice daily             | 33.0                        |
| f5f089af        | study star              | 379mg               | Three times daily       | 36.0                        |

10.dim_labOrder
| lab_order_id | lab_test_code | lab_name                   | lab_result_value | lab_result_units | lab_result_date        |
|--------------|---------------|----------------------------|------------------|------------------|------------------------|
| 6b8c290d     | L1abc0f       | Exactly career gl...       | 763.0            | mg/dL            | 2022-04-01 06:45:00    |
| b59e60ce     | L2386b0       | Exactly hear entire.       | 998.91           | mmol/L           | 2022-07-26 10:28:00    |
| ec562110     | L2386b0       | Exactly hear entire.       | 87.67            | mmol/L           | 2022-06-07 21:53:00    |
| 9cff85b7     | L2386b0       | Exactly hear entire.       | 44.35            | mmol/L           | 2024-06-05 04:09:00    |
| 6aca8f52     | Ld94071       | Better brother mu...       | 699.25           | mg/dL            | 2023-10-23 00:24:00    |

11.fact_visit
| visit_id | patient_id | insurance_id | billing_id | provider_id | location_id | primary_diagnosis_id | secondary_diagnosis_id | treatment_id | prescription_id | lab_order_id | visit_datetime         | visit_type |
|----------|------------|--------------|------------|-------------|-------------|-----------------------|-------------------------|--------------|------------------|--------------|------------------------|------------|
| 1        | ad38835e   | 76b67451     | 558298e2   | 65          | 408         | 1                     | NULL                    | 4            | NULL             | NULL         | 2023-08-14 08:42:00    | Follow-up  |
| 2        | 33fb4b4f   | 15607df9     | 04789365   | 12          | 296         | 6                     | 5                       | 4            | 7f2a75ec         | 6b8c290d     | 2022-03-29 06:45:00    | Follow-up  |
| 3        | 16bcaea5   | 1a62c237     | 068007ca   | 67          | 305         | 8                     | 7                       | 4            | cebb95c2         | b59e60ce     | 2022-07-25 10:28:00    | Specialist |
| 4        | cb7dee30   | cd80b868     | 462f09df   | 130         | 490         | 8                     | NULL                    | 2            | 9bc55eb7         | ec562110     | 2022-06-04 21:53:00    | Follow-up  |
| 5        | e0f4b68f   | d2b817f6     | 9fff1517   | 24          | 125         | 1                     | NULL                    | 2            | 09373a37         | 9cff85b7     | 2024-05-30 04:09:00    | Specialist |



## Support
If you need help with this project, feel free to reach out through the following channels:

Issue Tracker: [GitLab Issues](/issues)
Discussion Forum: [GitLab Discussions](/discussions)
Email: hs7569@g.rit.com

For bug reports, feature requests, or general questions, please create an issue with a detailed description.

### Roadmap
Planned future enhancements:

- Automate Tableau dashboard publishing using Tableau Server API.

- Add anomaly detection on billing data using machine learning.

- Add patient demographics analysis by region and age group.

## Contributing
We welcome contributions! Follow these steps to get started:

1. Fork the Repository
Click on the Fork button at the top of the repository page to create a copy of this project in your GitLab account.

2. Clone Your Forked Repository
```
git clone https://git.rc.rit.edu/s25-dsci-644-harish/project-3
```
```
cd project-3
```
3. Create a New Branch
```
git checkout -b feature-branch
```
4. Make Your Changes and Commit
Make your modifications, then commit your changes:
```
git add .
```
```
git commit -m "Added a new feature"
```
5. Push Your Changes
```
git push origin feature-branch
```
6. Create a Merge Request
Go to your GitLab repository and submit a Merge Request to the main branch.

## Authors and acknowledgment
Special thanks to contributors and open-source community members for making this project possible.


## License and Usage Restrictions

Copyright © 2025 Zimeng Lyu. All rights reserved.

This project was developed by Zimeng Lyu for the RIT DSCI-644 course, originally designed for GitLab CI/CD integration. It is shared publicly for portfolio and learning purposes.

🚫 **Usage Restriction:**  
This project **may not** be used as teaching material in any form (including lectures, assignments, or coursework) without explicit written permission from the author.

📩 For inquiries regarding usage permissions, please contact Zimeng Lyu at zimenglyu@mail.rit.e

## Project status
This project is no longer actively maintained. If you're interested in contributing or taking over maintenance, please reach out via hs7569@g.rit.edu

   

