"""Small Django fixtures for exercising joins, SQL and transaction rollback."""

from django.db import models


class Record(models.Model):
    uid = models.CharField(max_length=32, unique=True)
    name = models.CharField(max_length=100)
    is_type = models.BooleanField(default=False)
    type = models.ForeignKey("self", on_delete=models.CASCADE, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    extra_data = models.JSONField(null=True)


class Feature(models.Model):
    name = models.CharField(max_length=100)


class RecordJson(models.Model):
    record = models.ForeignKey(
        Record, on_delete=models.CASCADE, related_name="values_json"
    )
    feature = models.ForeignKey(Feature, on_delete=models.CASCADE)
    value = models.JSONField()


class RecordRecord(models.Model):
    record = models.ForeignKey(
        Record, on_delete=models.CASCADE, related_name="values_record"
    )
    feature = models.ForeignKey(Feature, on_delete=models.CASCADE)
    value = models.ForeignKey(
        Record, on_delete=models.CASCADE, related_name="links_record"
    )

    class Meta:
        unique_together = ("record", "feature", "value")
