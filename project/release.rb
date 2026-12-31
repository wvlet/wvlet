#!/usr/bin/env ruby

# Pushes the tag of a release. The tag alone starts every release workflow, and a published version
# can't be replaced, so stop at the first thing that isn't as expected.

def run(*cmd)
  puts cmd.join(" ")
  system(*cmd, exception: true)
end

def ask(question)
  print question
  answer = STDIN.gets
  abort("\nStopped: no answer") if answer.nil?
  answer.strip
end

current_branch = `git rev-parse --abbrev-ref HEAD`.strip
abort("release.rb must run on main branch. The current branch is #{current_branch}") unless current_branch == "main"

run("git", "fetch", "origin", "main", "refs/tags/v*:refs/tags/v*")
abort("This branch has commits that origin/main lacks") unless system("git", "merge-base", "--is-ancestor", "HEAD", "origin/main")

puts "commit to release: #{`git log -1 --format='%h %s (%cr)'`}"
behind = `git rev-list --count HEAD..origin/main`.to_i
if behind > 0
  # Releasing an older commit is right when native.yml has checked that one
  answer = ask("origin/main has #{behind} newer commits. Release this older commit (yes/no, default: no)? ")
  abort("Stopped. To release the newest commit, run git pull --ff-only first") unless answer == "yes"
end

last_tag = `git describe --tags --match 'v*' --abbrev=0`.chomp
last_version = last_tag.sub("v", "")
puts "last version: #{last_version}"

now = Time.new
(year, month, patch) = last_version.split('.').map{|x| x.to_i}

if year == now.year
  patch = patch + 1
else
  month = 1
  patch = 0
end
default_version = "#{now.year}.#{month}.#{patch}"
next_version = ask("next version (default: #{default_version})? ")
next_version = default_version if next_version.empty?

tag = "v#{next_version}"
run("git", "tag", "-a", "-m", "wvlet #{next_version}", tag)
begin
  run("git", "push", "--no-follow-tags", "origin", "refs/tags/#{tag}")
rescue
  # Else the next attempt takes it for the last release
  run("git", "tag", "-d", tag)
  raise
end
