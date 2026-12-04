"""Exercise real Compose interpolation so schema checks and DDL cannot hit different projects."""

import json
import os
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


@unittest.skipUnless(shutil.which("docker"), "Docker Compose CLI is required for config regression")
class TestHiveMetastoreRouting(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.configs = []
        env = os.environ.copy()
        env.pop("COMPOSE_PROJECT_NAME", None)
        for project in (None, "tracelake-routing-regression"):
            command = [
                "docker",
                "compose",
                "-f",
                str(ROOT / "docker-compose.yml"),
                "--env-file",
                str(ROOT / ".env.example"),
                "--profile",
                "full",
            ]
            if project:
                command.extend(["-p", project])
            command.extend(["config", "--format", "json"])
            result = subprocess.run(command, env=env, check=True, text=True, capture_output=True)
            cls.configs.append(json.loads(result.stdout))

    def test_preflight_and_schematool_select_the_unique_database_alias(self):
        for config in self.configs:
            with self.subTest(project=config["name"]):
                target = config["name"] + "-hive3-metastore-db"
                services = config["services"]
                for service in ("hive-metastore-init", "hive-metastore"):
                    self.assertEqual(services[service]["environment"]["HIVE_DB_HOST"], target)
                providers = [
                    name
                    for name, service in services.items()
                    if any(
                        target in (network or {}).get("aliases", [])
                        for network in service.get("networks", {}).values()
                    )
                ]
                self.assertEqual(providers, ["hive-metastore-db"])

    def test_project_override_cannot_reuse_another_projects_database_alias(self):
        first, second = self.configs
        self.assertEqual(first["name"], "tracelake")
        self.assertEqual(second["name"], "tracelake-routing-regression")
        hosts = [
            c["services"]["hive-metastore-init"]["environment"]["HIVE_DB_HOST"]
            for c in self.configs
        ]
        self.assertNotEqual(*hosts)

    def test_metadata_volume_and_team_endpoints_remain_unchanged(self):
        for config in self.configs:
            with self.subTest(project=config["name"]):
                services = config["services"]
                self.assertFalse(
                    any(
                        mount.get("source") == "hive-metastore-db-data"
                        for service in services.values()
                        for mount in service.get("volumes", [])
                    )
                )
                self.assertEqual(
                    services["hive-metastore-db"]["volumes"][0]["source"], "hive3-metastore-db-data"
                )
                self.assertEqual(services["hive-metastore-init"]["command"], ["initialize"])
                self.assertEqual(
                    services["hive-metastore-init"]["environment"]["INITIALIZE_SCHEMA"], "true"
                )
                self.assertEqual(
                    services["hive-metastore"]["environment"]["INITIALIZE_SCHEMA"], "false"
                )
                self.assertEqual(services["trino"]["ports"][0]["published"], "8082")
                self.assertEqual(services["trino"]["ports"][0]["target"], 8080)


if __name__ == "__main__":
    unittest.main()
