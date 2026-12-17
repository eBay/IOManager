#include <cstdlib>
#include <string>

#include <sisl/logging/logging.h>
#include <sisl/options/options.h>
#include <gtest/gtest.h>

#include <iomgr.hpp>
#include "kernel_drive_interface.hpp"

using namespace iomgr;

SISL_LOGGING_INIT(IOMGR_LOG_MODS, flip)

#define ENABLED_OPTIONS logging, iomgr, config
SISL_OPTIONS_ENABLE(ENABLED_OPTIONS)

namespace {
// --hdd_streams as passed on this run's command line, or its default.
uint32_t hdd_streams_option() { return SISL_OPTIONS["hdd_streams"].as< uint32_t >(); }
} // namespace

TEST(HddStreams, KnownModelUsesTable) {
    EXPECT_EQ(KernelDriveInterface::hdd_num_streams("HGST HUS726T6TAL"), 128u);
    EXPECT_EQ(KernelDriveInterface::hdd_num_streams("ST6000NM021A-2R7"), 128u);
}

TEST(HddStreams, UnknownModelFallsBackToOption) {
    EXPECT_EQ(KernelDriveInterface::hdd_num_streams("ST20000NM002H-3K"), hdd_streams_option());
}

TEST(HddStreams, EmptyModelFallsBackToOption) {
    EXPECT_EQ(KernelDriveInterface::hdd_num_streams(""), hdd_streams_option());
}

TEST(HddStreams, UnsetEnvGivesEmptyModel) {
    ::unsetenv("PRODUCTION_ID_data1");
    ::unsetenv("PRODUCTION_ID_data2");
    EXPECT_EQ(KernelDriveInterface::hdd_vendor_model(), "");
}

TEST(HddStreams, EnvGivesModel) {
    ::setenv("PRODUCTION_ID_data1", "ST20000NM002H-3K", 1 /* overwrite */);
    ::setenv("PRODUCTION_ID_data2", "ST20000NM002H-3K", 1 /* overwrite */);
    EXPECT_EQ(KernelDriveInterface::hdd_vendor_model(), "ST20000NM002H-3K");
    ::unsetenv("PRODUCTION_ID_data1");
    ::unsetenv("PRODUCTION_ID_data2");
}

int main(int argc, char* argv[]) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, ENABLED_OPTIONS);
    sisl::logging::SetLogger("test_hdd_streams");
    spdlog::set_pattern("[%D %H:%M:%S.%f] [%l] [%t] %v");
    return RUN_ALL_TESTS();
}
