{{ config(tags=['stg']) }}
-- One course = one text. The same course code of a university must not appear with different descriptions or
-- prerequisite codes in different programs (the DWH would make one dim_course row per variant and copy the skills).
-- Returns the courses that have more than one variant.
select university, course_code,
       count(distinct (course_description, description_source, prerequisite_code)) as variants
from {{ source('stg','obt_university') }}
where university is not null and course_code is not null
group by university, course_code
having count(distinct (course_description, description_source, prerequisite_code)) > 1
