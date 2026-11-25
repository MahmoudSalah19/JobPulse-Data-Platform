-- Inserts the Unknown row (key -1) into every dimension. Safe to run again:
-- it does nothing for a row that already exists. Used after every reset of a layer.
-- The caller sets the schema first:  \set sch stg   (or)   \set sch dwh

INSERT INTO :"sch".dim_job (job_key, job_id, title, link) VALUES (-1, 'Unknown', 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_company (company_key, company) VALUES (-1, 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_location (location_key, full_location, country, city, region) VALUES (-1, 'Unknown', 'Unknown', 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_applicant_level (applicant_key, education_level, exp_level, experience_band) VALUES (-1, 'Unknown', 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_salary_terms (salary_key, salary_currency, salary_period) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_work (work_key, work_types, workplace) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_university (university_key, university, data_origin) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_faculty (faculty_key, faculty, degree_level) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_program (program_key, program_code, program_name) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_course (course_key, course_code, course_name) VALUES (-1, 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_term (term_key) VALUES (-1) ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_skill (skill_key, skill_name) VALUES (-1, 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_role (role_key, role_name) VALUES (-1, 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO :"sch".dim_date (date_key) VALUES (-1) ON CONFLICT DO NOTHING;
