import unittest
from concurrent.futures import ThreadPoolExecutor

from cgroup_reclaim_handoff.config import ReclaimConfig
from cgroup_reclaim_handoff.controller import MemoryReclaimController
from cgroup_reclaim_handoff.errors import PageBusyError
from cgroup_reclaim_handoff.models import PageKind, OperationState, Tier
from cgroup_reclaim_handoff.verify import assert_invariants


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_handoff_reclaim_and_completion(self):
        config = ReclaimConfig(
            max_reclaim_candidates_per_tick=64,
            max_metadata_bytes=16 * 1024 * 1024,
        )
        controller = MemoryReclaimController(config)
        groups = []
        for index, tier in enumerate((Tier.CRITICAL, Tier.BATCH, Tier.FILE_CACHE)):
            old = controller.add_cgroup(
                f"concurrent-{index}", tier, protected=(index == 0), epoch=1
            )
            new = controller.add_cgroup(
                f"concurrent-{index}", tier, protected=(index == 0), epoch=2
            )
            groups.append((old, new))
            for pid in range(9000 + index * 10, 9004 + index * 10):
                controller.add_process(pid, f"pid-{pid}", old.cgroup_id, old.token)

        page_id = 100000
        kinds = (
            PageKind.CLEAN_FILE,
            PageKind.DIRTY_FILE,
            PageKind.ANON,
            PageKind.PINNED,
        )
        for index, (old, _new) in enumerate(groups):
            for offset in range(120):
                kind = kinds[offset % len(kinds)]
                controller.add_page(
                    page_id,
                    kind,
                    old.cgroup_id,
                    old.token,
                    owner_pid=9000 + index * 10 + offset % 4,
                    dirty=kind == PageKind.DIRTY_FILE,
                    pinned_reason="concurrent-pin" if kind == PageKind.PINNED else None,
                )
                page_id += 1
            controller.submit_reclaim_request(old.cgroup_id, old.token, 120)

        controller.schedule_reclaim(budget_pages=180)
        errors: list[BaseException] = []

        def move_work() -> None:
            try:
                for index, (old, new) in enumerate(groups):
                    for pid in range(9000 + index * 10, 9004 + index * 10):
                        controller.move_process(pid, new.token)
                    for page in list(controller.pages.values()):
                        if (
                            page.owner_token == old.token
                            and page.page_id % 7 == 0
                            and page.state.value == "resident"
                        ):
                            try:
                                controller.migrate_page_now(page.page_id, new.token)
                            except PageBusyError:
                                pass
            except BaseException as exc:  # pragma: no cover - reported by test
                errors.append(exc)

        def reclaim_work() -> None:
            try:
                for _ in range(20):
                    controller.schedule_reclaim(budget_pages=32)
            except BaseException as exc:  # pragma: no cover - reported by test
                errors.append(exc)

        def complete_work() -> None:
            try:
                for _ in range(20):
                    pending = [
                        operation.op_id
                        for operation in controller.operations.values()
                        if operation.state == OperationState.WRITEBACK_PENDING
                    ]
                    for operation_id in pending[:10]:
                        controller.complete_writeback(operation_id)
            except BaseException as exc:  # pragma: no cover - reported by test
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = [
                executor.submit(move_work),
                executor.submit(complete_work),
                *[executor.submit(reclaim_work) for _ in range(5)],
            ]
            for future in futures:
                future.result(timeout=30)

        self.assertFalse(errors, [repr(error) for error in errors[:3]])
        controller.complete_due_writebacks()
        result = assert_invariants(controller)
        self.assertGreater(result["counts"]["charged_operations"], 0)


if __name__ == "__main__":
    unittest.main()
