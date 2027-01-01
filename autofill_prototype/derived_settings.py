"""Settings for the derived slots (design 4.2). Each can be set in the environment."""
import os

# Degree levels from lowest to highest, comma separated; each level lists the words that mean it, joined by "|".
DEGREE_LEVELS = os.environ.get(
    "AUTOFILL_DEGREE_LEVELS",
    "highschool|high school|diploma|ged,associate|aa|as|aas,bachelor|bachelors|bs|ba|bsc|btech|be,"
    "master|masters|ms|ma|msc|mba|mtech|me,doctor|doctorate|phd|dphil|md|jd")
