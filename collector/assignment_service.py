"""Database operations for temporal sensor-to-location assignments."""

from datetime import datetime

from models import Location


ADVISORY_LOCK_NAMESPACE = 1852142690


async def assign_sensor_location(
    pool,
    sensor_id: int,
    location_name: str,
    effective_at: datetime,
    changed_by: str | None,
) -> Location:
    """Assign a sensor to a location from an aware timestamp, preserving history.

    The transaction uses a per-sensor advisory lock so the restricted Web role does
    not need UPDATE privileges on the sensors table merely to serialize changes.
    """
    if effective_at.tzinfo is None or effective_at.utcoffset() is None:
        raise ValueError("effective_at must be timezone-aware.")

    location_name = (location_name or "").strip()
    if not location_name or len(location_name) > 80:
        raise ValueError("Location name must contain between 1 and 80 characters.")
    if any(ord(char) < 32 or ord(char) == 127 for char in location_name):
        raise ValueError("Location name contains control characters.")

    if changed_by is not None:
        if not isinstance(changed_by, str):
            raise ValueError("changed_by must be a string or None.")

        if any(ord(char) < 32 or ord(char) == 127 for char in changed_by):
            raise ValueError("changed_by contains control characters.")

        changed_by = changed_by.strip()

        if not changed_by or len(changed_by) > 128:
            raise ValueError(
                "changed_by must contain between 1 and 128 characters."
            )

    if pool is None or pool.closed:
        raise RuntimeError("Assignment database pool is unavailable.")

    async with pool.connection() as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s);",
                    (ADVISORY_LOCK_NAMESPACE, sensor_id),
                )

                await cur.execute(
                    "SELECT id FROM public.sensors WHERE id = %s;",
                    (sensor_id,),
                )
                if await cur.fetchone() is None:
                    raise ValueError(f"Unknown sensor ID: {sensor_id}")

                await cur.execute(
                    """
                    INSERT INTO public.locations (name)
                    VALUES (%s)
                    ON CONFLICT (lower(name)) DO NOTHING
                    RETURNING id, name;
                    """,
                    (location_name,),
                )
                row = await cur.fetchone()
                if row is None:
                    await cur.execute(
                        "SELECT id, name FROM public.locations WHERE lower(name) = lower(%s);",
                        (location_name,),
                    )
                    row = await cur.fetchone()
                if row is None:
                    raise RuntimeError("Unable to resolve the requested location.")
                location_id, resolved_location_name = row

                await cur.execute(
                    """
                    SELECT id, location_id, assigned_at
                    FROM public.sensor_assignments
                    WHERE sensor_id = %s
                      AND assigned_at <= %s
                      AND (removed_at IS NULL OR removed_at > %s)
                    ORDER BY assigned_at DESC
                    LIMIT 2;
                    """,
                    (sensor_id, effective_at, effective_at),
                )
                active_assignments = await cur.fetchall()
                if len(active_assignments) > 1:
                    raise RuntimeError(
                        f"Overlapping assignments detected for sensor {sensor_id}."
                    )

                await cur.execute(
                    """
                    SELECT assigned_at
                    FROM public.sensor_assignments
                    WHERE sensor_id = %s AND assigned_at > %s
                    ORDER BY assigned_at
                    LIMIT 1;
                    """,
                    (sensor_id, effective_at),
                )
                next_assignment = await cur.fetchone()
                next_start = next_assignment[0] if next_assignment else None

                previous_location_id = (
                    active_assignments[0][1] if active_assignments else None
                )
                changed = previous_location_id != location_id

                if changed:
                    if active_assignments:
                        assignment_id, _old_location_id, assigned_at = active_assignments[0]
                        if assigned_at == effective_at:
                            # Replace an assignment beginning at this exact instant;
                            # never create an invalid zero-length historical interval.
                            await cur.execute(
                                """
                                UPDATE public.sensor_assignments
                                SET location_id = %s
                                WHERE id = %s;
                                """,
                                (location_id, assignment_id),
                            )
                        else:
                            await cur.execute(
                                """
                                UPDATE public.sensor_assignments
                                SET removed_at = %s
                                WHERE id = %s;
                                """,
                                (effective_at, assignment_id),
                            )
                            await cur.execute(
                                """
                                INSERT INTO public.sensor_assignments
                                    (sensor_id, location_id, assigned_at, removed_at)
                                VALUES (%s, %s, %s, %s);
                                """,
                                (sensor_id, location_id, effective_at, next_start),
                            )
                    else:
                        await cur.execute(
                            """
                            INSERT INTO public.sensor_assignments
                                (sensor_id, location_id, assigned_at, removed_at)
                            VALUES (%s, %s, %s, %s);
                            """,
                            (sensor_id, location_id, effective_at, next_start),
                        )

                    if changed_by is not None:
                        await cur.execute(
                            """
                            INSERT INTO public.sensor_assignment_audit
                                (sensor_id, previous_location_id, new_location_id,
                                 effective_at, changed_by)
                            VALUES (%s, %s, %s, %s, %s);
                            """,
                            (
                                sensor_id,
                                previous_location_id,
                                location_id,
                                effective_at,
                                changed_by,
                            ),
                        )

    return Location(db_id=location_id, name=resolved_location_name)
