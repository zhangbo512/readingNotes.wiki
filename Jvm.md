# Java class文件结构
* [class 文件结构](https://www.jianshu.com/p/68520593b999)
* [class 文件结构2](https://blog.csdn.net/wowwilliam0/article/details/81383676)

|  类型  | 名称 |  数量 |
|  ----  | ----  | ----|
| u4  |magic | 1|
| u2  | minor_version | 1|
| u2  | major_version | 1|
| u2  | constant_pool_count | 1|
| cp_info | constant_pool | constant_pool_count - 1|
| u2  | access_flags | 1|
| u2  | this_class | 1|
| u2  | super_class | 1|
| u2  | interfaces_count | 1|
| u2  | interfaces | interfaces_count |
| u2  | fields_count | 1|
| field_info  | fields | fields_count |
| u2  | methods_count | 1|
| method_info  | methods | methods_count |
| u2  | attributes_count | 1|
| attribute_info  | attributes | attributes_count |



# 你知道怎么用javap -C 嘛？
[javap](https://blog.csdn.net/junsure2012/article/details/7099222)

````
public class Main {
     public static void main(String[] args) {
          int a = 3;
          int b =4;
          int c =3;
     }
}

javac Main.java

hexdump -C Main.class

00000000  ca fe ba be 00 00 00 34  00 0f 0a 00 03 00 0c 07  |.......4........|
00000010  00 0d 07 00 0e 01 00 06  3c 69 6e 69 74 3e 01 00  |........<init>..|
00000020  03 28 29 56 01 00 04 43  6f 64 65 01 00 0f 4c 69  |.()V...Code...Li|
00000030  6e 65 4e 75 6d 62 65 72  54 61 62 6c 65 01 00 04  |neNumberTable...|
00000040  6d 61 69 6e 01 00 16 28  5b 4c 6a 61 76 61 2f 6c  |main...([Ljava/l|
00000050  61 6e 67 2f 53 74 72 69  6e 67 3b 29 56 01 00 0a  |ang/String;)V...|
00000060  53 6f 75 72 63 65 46 69  6c 65 01 00 09 4d 61 69  |SourceFile...Mai|
00000070  6e 2e 6a 61 76 61 0c 00  04 00 05 01 00 04 4d 61  |n.java........Ma|
00000080  69 6e 01 00 10 6a 61 76  61 2f 6c 61 6e 67 2f 4f  |in...java/lang/O|
00000090  62 6a 65 63 74 00 21 00  02 00 03 00 00 00 00 00  |bject.!.........|
000000a0  02 00 01 00 04 00 05 00  01 00 06 00 00 00 1d 00  |................|
000000b0  01 00 01 00 00 00 05 2a  b7 00 01 b1 00 00 00 01  |.......*........|
000000c0  00 07 00 00 00 06 00 01  00 00 00 01 00 09 00 08  |................|
000000d0  00 09 00 01 00 06 00 00  00 2b 00 01 00 04 00 00  |.........+......|
000000e0  00 07 06 3c 07 3d 06 3e  b1 00 00 00 01 00 07 00  |...<.=.>........|
000000f0  00 00 12 00 04 00 00 00  03 00 02 00 04 00 04 00  |................|
00000100  05 00 06 00 06 00 01 00  0a 00 00 00 02 00 0b     |...............|
0000010f

javap -C Main.clss

Compiled from "Main.java"
public class Main {
  public Main();
    Code:
       0: aload_0
       1: invokespecial #1                  // Method java/lang/Object."<init>":()V
       4: return

  public static void main(java.lang.String[]);
    Code:
       0: iconst_3
       1: istore_1
       2: iconst_4
       3: istore_2
       4: iconst_3
       5: istore_3
       6: return
}
````


# 类加载机制
[类加载机制](https://www.cnblogs.com/ysocean/p/11427536.html)
* 装载
  1、类文件加载：ClassLoader
* 验证
   
* 准备
  
* 解析
  1. 将常量池中的符号引用替换为直接引用的过程
* 初始化

# 内存模型
* 线程共享:方法区、堆区
* 线程安全：程序计数器、虚拟机栈

## 虚拟机栈的进栈出栈详情
* javac => .Class
* javap -c .class => .txt

## Person p = new Person()经历了什么？
这里假设类还未初始化
1. 检查类是否初始化
2. 如果类还未初始化则进行类的初始化
3. 加载.class文件到方法区
4. 寻找合适的类加载器 ClassLoader,也可以自定义类加载器进行加载。在quartz中实现了从数据库中加载实现了 job的类
5. 检查 类文件的合法性。类文件的基本结构： 魔数、版本号、接口数量、属性数量、方法数量、接口池、方法池、属性池等等。都是以常量和表格的形式存的结构存在
6. 符号引用变为直接的地址引用。
7. 类变量初始化。注意这里的初始化:static final/static的区别
8. 在本类初始化之前还需要检测其父类是否已经初始化，如果父类未初始化则先加载父类。
9. 在类初始化的时候会有一个锁，即同一时间只能有一个线程对类进行初始化。并且一个类在类加载器和类名相同的情况下只能加载一次。线程安全的懒加载也可以基于此特性进行实现。
10. Person p = new Person() 这个过程也是可以重排的，是线程不安全的。会在虚拟机栈定义一个变量p,new Person()会在堆区开辟一块空间并根据构造方法主席那个属性的初始化，最后将p指向这个空间的地址。[对象发布与逃逸](https://www.jianshu.com/p/04a68df0558a)

# JVM运行时数据区
* 虚拟机栈：线程、方法[参数、局部变量、方法描述符、方法返回描述符]
* 堆区：线程共享 old/young
* 程序计数器
* 方法区

# 垃圾回收
* GC可达性分析
* GCRoot:类变量、常量、虚拟机栈的引用
* 重复扫描
* 空间碎片 -》  标记清除、复制、标记整理
* 老年代[标记整理]、新生代[复制算法 Eden、S0、S1]
* 新生代 -> 老年代
* 对象的年龄
* 常见的垃圾回收器

   



  
   