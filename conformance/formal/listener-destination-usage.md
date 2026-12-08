# Destination usage accounting

Installed and committed rows consume the same logical budget. Reserve once in the immediate transaction with insertion; retries and fence advancement do not alter usage. Open-time aggregate validation and offline migration preserve existing rows; missing singleton or mismatched counters fail closed. Stop older binaries before migration. No physical memory guarantee or deletion. Hosted Rust execution pending.
