"""Register the weekly marketplace digest callback."""

import os

from marketplace_digest import InfraiClient


def main() -> None:
    task_url = os.environ["DIGEST_TASK_URL"]
    result = InfraiClient.from_environment().create_cron(
        cron_expr="0 8 * * 1",
        task=task_url,
    )
    print(f"scheduled weekly digest: {result['job_id']}")


if __name__ == "__main__":
    main()

