PHASE = "expand"

SQL = """
ALTER TABLE runs ADD COLUMN host TEXT;
ALTER TABLE runs ADD COLUMN end_reason TEXT;
"""
