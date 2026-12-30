#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string_view>

#include "IRListSettings.h"
#include "NLExecutor.h"
#include "NLProgramRows.h"
#include "NLStepBuffers.h"

#include "KeptViewsTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The top-level loop over the people builds a string, a list and a map on each of its steps
constexpr std::string_view BUILDS_IN_THE_LOOP = "MATCH (n:Person) "
                                                "RETURN toUpper(n.name) AS name, [n.name, n.age] AS pair, "
                                                "{name: n.name, age: n.age} AS person";

// Joined by handle, the two lists take a slot each step and are laid out for the output
constexpr std::string_view JOINS_IN_THE_LOOP = "MATCH (n:Person) RETURN [n.name] + [n.dob] AS joined";

// The step buffers a release names that @param holds says hold something
template <typename Holds>
size_t countStepBuffers(const NLFunctionData* data, Holds holds) {
    const NLReleaseData* releaseData = static_cast<const NLReleaseData*>(data);

    return std::ranges::count_if(releaseData->getReleases(), [&holds](const NLHolderRelease& release) {
        NLStepBuffers* stepBuffers = release.getIf<NLStepBuffers>();
        return stepBuffers && holds(stepBuffers);
    });
}

size_t releasedStepBufferCount(const NLFunctionData* data) {
    return countStepBuffers(data, [](NLStepBuffers* stepBuffers) { return true; });
}

// The steps a release names whose buffer @param Buffer still holds a chunk
template <auto Buffer>
size_t holdingChunks(const NLFunctionData* data) {
    return countStepBuffers(data, [](NLStepBuffers* stepBuffers) { return (stepBuffers->*Buffer)().holdsChunks(); });
}

size_t holdingLayoutWork(const NLFunctionData* data) {
    return countStepBuffers(data, [](NLStepBuffers* stepBuffers) { return stepBuffers->listLayoutWork().capacity() != 0; });
}

}

// A loop the function body runs once frees every buffer its steps own when it exits, the
// chunks a cleared buffer keeps for its next fill included
class StepBuffersReleaseTest : public KeptViewsTest {
};

TEST_F(StepBuffersReleaseTest, freesTheListMapAndStringBuffersOfTheStepsOfALoopThatExited) {
    size_t stepBuffers = 0;
    storedValueCount(BUILDS_IN_THE_LOOP, &NLExecutor::runRelease, &releasedStepBufferCount, stepBuffers);
    EXPECT_GT(stepBuffers, 0u);

    size_t lists = 1;
    storedValueCount(BUILDS_IN_THE_LOOP, &NLExecutor::runRelease, &holdingChunks<&NLStepBuffers::listBuffer>, lists);
    EXPECT_EQ(lists, 0u);

    size_t maps = 1;
    storedValueCount(BUILDS_IN_THE_LOOP, &NLExecutor::runRelease, &holdingChunks<&NLStepBuffers::mapBuffer>, maps);
    EXPECT_EQ(maps, 0u);

    size_t strings = 1;
    storedValueCount(BUILDS_IN_THE_LOOP, &NLExecutor::runRelease, &holdingChunks<&NLStepBuffers::stringBuffer>, strings);
    EXPECT_EQ(strings, 0u);
}

TEST_F(StepBuffersReleaseTest, freesTheSlotsAndTheLayoutWorkOfTheStepsOfALoopThatExited) {
    const bool joinsByDefault = IRListSettings::joinsEveryList();
    IRListSettings::setJoinsEveryList(true);

    size_t slots = 1;
    storedValueCount(JOINS_IN_THE_LOOP, &NLExecutor::runRelease, &holdingChunks<&NLStepBuffers::listSlots>, slots);
    EXPECT_EQ(slots, 0u);

    size_t layoutWork = 1;
    storedValueCount(JOINS_IN_THE_LOOP, &NLExecutor::runRelease, &holdingLayoutWork, layoutWork);
    EXPECT_EQ(layoutWork, 0u);

    IRListSettings::setJoinsEveryList(joinsByDefault);
}
