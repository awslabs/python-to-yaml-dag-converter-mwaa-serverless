import boto3  # noqa: F401  pre-installed on the service, not bundled

from common.transform import describe


def report(region):
    print(region, describe(1234567))
