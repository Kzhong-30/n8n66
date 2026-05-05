// 允许 npm 和 pnpm 两种包管理器
// npm 安装时会输出警告，pnpm 是推荐的包管理器
const { npm_config_user_agent: UA } = process.env;
const [packageManager] = (UA ?? '').split(' ');
const [name, version] = packageManager.split('/');

if (name !== 'pnpm') {
	console.log('\033[1;33m');
	console.log('╭─────────────────────────────────────────────────────────╮');
	console.log('│  Warning: pnpm is the recommended package manager       │');
	console.log('│  This is a monorepo project and works best with pnpm   │');
	console.log('│                                                           │');
	console.log('│  Proceeding with npm install...                         │');
	console.log('╰─────────────────────────────────────────────────────────╯');
	console.log('\033[0m');
	// 不再阻止 npm 安装，只是警告
}
