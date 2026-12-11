#include <franka/gripper.h>
#include <franka/robot.h>

#include <chrono>
#include <csignal>
#include <exception>
#include <iomanip>
#include <iostream>
#include <thread>

namespace {
volatile std::sig_atomic_t stop_requested = 0;

void stop(int) {
  stop_requested = 1;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 3) {
    std::cerr << "usage: read_startup_pose ARM_IP GRIPPER_IP\n";
    return 2;
  }
  std::signal(SIGTERM, stop);
  std::signal(SIGINT, stop);
  try {
    // Only state reads. This helper never starts a controller or commands a motion.
    franka::Robot robot(argv[1], franka::RealtimeConfig::kIgnore);
    franka::Gripper gripper(argv[2]);
    std::cout << std::setprecision(10);
    while (!stop_requested) {
      const auto arm = robot.readOnce();
      const auto hand = gripper.readOnce();
      std::cout << '[';
      for (double joint : arm.q) {
        std::cout << joint << ',';
      }
      std::cout << hand.width << ',' << hand.max_width << ']' << std::endl;
      std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
