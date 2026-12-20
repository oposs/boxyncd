# Homebrew formula for boxyncd. This repository is its own tap.
#
# The release build rewrites the version line, the four sha256 lines by their
# marker comments and the bottle block between the BOTTLE markers. Keep the
# markers, and keep each url line directly above its sha256 line.
class Boxyncd < Formula
  desc "Bidirectional Box.com file sync daemon"
  homepage "https://github.com/oposs/boxyncd"
  version "0.11.0"
  license "MIT"

  # BOTTLE-START
  bottle do
    root_url "https://github.com/oposs/boxyncd/releases/download/v0.11.0"
    sha256 cellar: :any_skip_relocation, arm64_big_sur: "96dd422f9476f0d61060e8a7afca8eb68030d5313e053c2759148e19488ad76e"
  end
  # BOTTLE-END

  on_macos do
    on_arm do
      url "https://github.com/oposs/boxyncd/releases/download/v#{version}/boxyncd-#{version}-aarch64-apple-darwin.tar.gz"
      sha256 "d65fad16af59d55ac20b402f4cc10620838520fd2b752882b6e9947076f20640" # mac-arm
    end
    on_intel do
      url "https://github.com/oposs/boxyncd/releases/download/v#{version}/boxyncd-#{version}-x86_64-apple-darwin.tar.gz"
      sha256 "bf0fb81f6b65d24244ccc3a97b2d82f898412c7d829425faa190453cd5df17c2" # mac-x86
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/oposs/boxyncd/releases/download/v#{version}/boxyncd-#{version}-x86_64-unknown-linux-musl.tar.gz"
      sha256 "5af99e92915752846677b4faad09beacf7cd6334591b21641346272b4cd65c19" # linux-x86
    end
    on_arm do
      url "https://github.com/oposs/boxyncd/releases/download/v#{version}/boxyncd-#{version}-aarch64-unknown-linux-musl.tar.gz"
      sha256 "90048e76d94c0379d4f7f143bc37f0e0d3288b15aaedb0ce6b4a840f937c8138" # linux-arm
    end
  end

  def install
    bin.install "boxyncd"
    Dir["man/*.[1-9]"].each { |page| (man/"man#{page[-1]}").install page }
    pkgshare.install "config/boxyncd.example.toml"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/boxyncd --version")
  end
end
