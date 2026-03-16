import os
from datetime import datetime, timedelta

LOGS_DIR = os.path.join(os.path.dirname(__file__), "Logs")


def clean_logs(cluster: str, logs_dir: str = LOGS_DIR, max_age_days: int = 7, log_type: str = "utilization") -> list[str]:
    """
    Delete log files older than max_age_days for the given cluster.

    Log files are expected to follow the naming convention:
        {cluster}_{log_type}_{YYYY-MM-DD}.log

    Args:
        cluster:      Cluster prefix to target (e.g. "us", "ca", "eu", "ru", "au").
        logs_dir:     Directory containing log files. Defaults to ./Logs.
        max_age_days: Files older than this many days are deleted. Defaults to 7.
        log_type:     Log type segment in the filename (e.g. "utilization", "etl"). Defaults to "utilization".

    Returns:
        List of deleted file paths.
    """
    cluster = cluster.lower()
    cutoff = datetime.now() - timedelta(days=max_age_days)
    prefix = f"{cluster}_{log_type}_"
    deleted = []

    for filename in os.listdir(logs_dir):
        if not filename.startswith(prefix) or not filename.endswith(".log"):
            continue

        # Parse date from filename: {cluster}_utilization_YYYY-MM-DD.log
        date_part = filename[len(prefix):].removesuffix(".log")
        # Handle duplicates like "au_utilization_2025-09-15 (1).log"
        date_part = date_part.split(" ")[0]
        try:
            file_date = datetime.strptime(date_part, "%Y-%m-%d")
        except ValueError:
            continue

        if file_date < cutoff:
            full_path = os.path.join(logs_dir, filename)
            os.remove(full_path)
            deleted.append(full_path)

    return deleted


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Remove old utilization logs for a cluster.")
    parser.add_argument("cluster", help="Cluster to clean (e.g. us, ca, eu, ru, au)")
    parser.add_argument("--days", type=int, default=7, help="Delete logs older than this many days (default: 7)")
    args = parser.parse_args()

    removed = clean_logs(args.cluster, max_age_days=args.days)
    if removed:
        print(f"Deleted {len(removed)} log(s) for cluster '{args.cluster}':")
        for path in removed:
            print(f"  {path}")
    else:
        print(f"No logs older than {args.days} days found for cluster '{args.cluster}'.")
