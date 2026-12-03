"""Verify the Chapter 9 result in a short-lived Spark Docker container."""

from pathlib import Path
import subprocess


COMPANION = Path(__file__).resolve().parents[2]


def main():
    command = ["docker", "run", "--rm", "--network", "none", "--env", "SPARK_LOCAL_IP=127.0.0.1",
               "--hostname", "join-lab", "--add-host", "join-lab:127.0.0.1", "--mount",
               f"type=bind,source={COMPANION},target=/lab,readonly", "spark:4.0.1-java21-python3",
               "/opt/spark/bin/spark-submit", "--master", "local[2]", "--conf", "spark.ui.enabled=false",
               "/lab/chapters/09/join_lab.py"]
    subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
