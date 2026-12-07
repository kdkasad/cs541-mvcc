cmake_minimum_required(VERSION 3.28)
project(cs541_mvcc VERSION 0.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# For mutexes (and threads once we get to that)
find_package(Threads REQUIRED)

add_library(cs541_mvcc src/adaptive.cpp src/store.cpp src/transaction.cpp src/version.cpp)
target_include_directories(cs541_mvcc PUBLIC include)
target_compile_features(cs541_mvcc PUBLIC cxx_std_23)
target_link_libraries(cs541_mvcc PUBLIC Threads::Threads)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(cs541_mvcc PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(svl svl/svl.cpp)
target_include_directories(svl PUBLIC svl)
target_compile_features(svl PUBLIC cxx_std_23)
target_link_libraries(svl PUBLIC Threads::Threads)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(svl PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(cs541_mvcc_demo src/main.cpp)
target_link_libraries(cs541_mvcc_demo PRIVATE cs541_mvcc)

add_executable(cs541_mvcc_phased bench/phased_main.cpp bench/phased.cpp bench/workload.cpp)
target_link_libraries(cs541_mvcc_phased PRIVATE cs541_mvcc svl)
add_executable(cs541_mvcc_suite bench/suite.cpp bench/phased.cpp bench/workload.cpp)
target_link_libraries(cs541_mvcc_suite PRIVATE cs541_mvcc svl)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(cs541_mvcc_phased PRIVATE -Wall -Wextra -Wpedantic)
    target_compile_options(cs541_mvcc_suite PRIVATE -Wall -Wextra -Wpedantic)
endif()

include(CTest)
if(BUILD_TESTING)
    add_executable(cs541_mvcc_tests tests/tests.cpp)
    target_link_libraries(cs541_mvcc_tests PRIVATE cs541_mvcc)
    foreach(test_name IN ITEMS
        simple_read_existing
        simple_read_missing
        read_ignores_earlier_uncommitted_write
        read_ignores_later_uncommitted_write
        simple_scan
        read_after_commit
        read_before_and_after_commit
        conflicting_writes_abort_second_writer
        aborted_write_is_ignored
        write_after_aborted_write_succeeds
        non_repeatable_read_is_aborted
        version_created_and_invalidated_within_read_transaction
        non_conflicting_writes_both_commit
        read_stale_version_from_aborted_writer
        parallel_reads_partitioned_keys
        parallel_writes_partitioned_keys
        repeated_writes
        parallel_transfers_preserve_total
        parallel_transfers_preserve_total_pessimistic
        parallel_transfers_preserve_total_mixed
        parallel_write_skew_prevented_optimistic
        parallel_write_skew_prevented_pessimistic
        parallel_write_skew_prevented_mixed
        pessimistic_read_sees_latest_commit
        read_lock_delays_writer_commit
        optimistic_writer_honors_read_lock
        read_lock_on_write_locked_version_delays_writer
        no_more_read_locks_after_last_release
        read_lock_upgrade
        pessimistic_write_skew_is_prevented
        pessimistic_concurrent_write_skew_is_prevented
        pessimistic_abort_releases_locks
        adaptive_switches_to_faster_mode
        adaptive_stays_in_faster_mode
        adaptive_follows_changing_conditions
    )
        add_test(NAME ${test_name} COMMAND cs541_mvcc_tests ${test_name})
        set_tests_properties(${test_name} PROPERTIES TIMEOUT 60)
    endforeach()

    add_executable(svl_tests svl/tests.cpp)
    target_link_libraries(svl_tests PRIVATE svl)
    add_test(NAME svl_tests COMMAND svl_tests)
    set_tests_properties(svl_tests PROPERTIES TIMEOUT 60)
endif()
